#include "cfmdc/core/Application.h"

#include <spdlog/spdlog.h>

#include <algorithm>
#include <atomic>
#include <csignal>
#include <filesystem>
#include <format>
#include <stdexcept>
#include <thread>

#include "cfmdc/utils/Helpers.h"
#include "cfmdc/utils/TimeUtils.h"

namespace cfmdc
{

namespace
{

constexpr auto kInterruptiblePollSlice = std::chrono::milliseconds(100);

// Global flag for graceful shutdown
std::atomic<bool> g_shutdown_requested{false};
static_assert(std::atomic<bool>::is_always_lock_free, "Signal flag must be lock-free");

// Signal handler for graceful shutdown
void signal_handler(int signal)
{
    (void)signal;
    g_shutdown_requested.store(true, std::memory_order_release);
}

} // namespace

Application::Application(std::string_view config_file)
{
    config_ = std::make_unique<Config>(std::string(config_file));
}

void Application::run()
{
    g_shutdown_requested.store(false, std::memory_order_release);

    // Install signal handlers for graceful shutdown
    std::signal(SIGINT, signal_handler);  // Ctrl+C
    std::signal(SIGTERM, signal_handler); // Termination request
#ifdef _WIN32
    std::signal(SIGBREAK, signal_handler); // Ctrl+Break on Windows
#else
    std::signal(SIGHUP, signal_handler); // Terminal hangup on POSIX
#endif

    // Capture startup session dates in fixed UTC+8 (Asia/Shanghai) at the very beginning
    // before TD/MD connection retries so session windows stay accurate across slow startups.
    const auto session_dates = time_utils::compute_china_session_dates(std::chrono::system_clock::now());

    ensure_flow_directory();

    // Initialize trader SPI with strict sequential retry across front servers
    if (!init_trader_with_retry())
    {
        trader_spi_.reset();
        if (g_shutdown_requested.load(std::memory_order_acquire))
        {
            return;
        }
        throw std::runtime_error("All trader front servers failed");
    }

    // Parse subscription list, issue one full-market query, resolve locally,
    // and immediately release the TD session before initializing MdSpi.
    const std::vector<std::string> requested_instruments = parse_subscription_list_string(config_->subscription_list());
    if (!requested_instruments.empty())
    {
        spdlog::info("Parsed {} instruments from subscription list", requested_instruments.size());
    }

    const bool query_ok = query_instruments(requested_instruments);
    trader_spi_.reset();
    if (!query_ok)
    {
        return;
    }

    // Initialize market data SPI with strict sequential retry across front servers
    if (!init_md_with_retry())
    {
        md_spi_.reset();
        if (g_shutdown_requested.load(std::memory_order_acquire))
        {
            return;
        }
        throw std::runtime_error("All market data front servers failed");
    }

    // MdSpi now owns its isolated session credentials (with AuthCode scrubbed);
    // scrub all remaining credentials from Config so they do not linger in heap memory.
    config_->clear_secrets();

    // Configure MdSpi with authoritative TradingDay from TraderSpi and startup session dates
    md_spi_->set_trading_day_and_action_days(trading_day_, session_dates.base_action_day, session_dates.next_action_day,
                                             session_dates.startup_time_hms);

    // Subscribe to market data
    if (!subscribe_market_data())
    {
        (void)md_spi_->shutdown();
        md_spi_.reset();
        return;
    }

    spdlog::info("Market data subscription successful, starting to receive data...");
    spdlog::info("Press Ctrl+C to stop the application");

    // Main event loop with graceful shutdown and mid-session disconnect failover support
    constexpr auto kHealthCheckInterval = std::chrono::milliseconds(100);
    constexpr auto kStatsInterval = std::chrono::minutes(1);
    auto next_stats = std::chrono::steady_clock::now() + kStatsInterval;
    while (!g_shutdown_requested.load(std::memory_order_acquire))
    {
        std::this_thread::sleep_for(kHealthCheckInterval);
        md_spi_->check_pipeline_health();
        if (md_spi_->has_fatal_pipeline_error())
        {
            const bool timed_out = md_spi_->has_disconnect_timeout();
            const bool storage_closed_cleanly = md_spi_->shutdown();
            md_spi_.reset();
            if (timed_out)
            {
                throw std::runtime_error(storage_closed_cleanly
                                             ? "Market data session exceeded DisconnectTimeout (Parquet closed cleanly "
                                               "for supervisor failover)"
                                             : "Market data session exceeded DisconnectTimeout and storage failed "
                                               "during close");
            }
            throw std::runtime_error("Market data storage or re-subscription pipeline failed");
        }

        const auto now = std::chrono::steady_clock::now();
        if (now >= next_stats)
        {
            md_spi_->log_statistics();
            next_stats = now + kStatsInterval;
        }
    }

    spdlog::info("Shutdown signal received, flushing Parquet storage and releasing SPIs...");

    const bool storage_shutdown_succeeded = md_spi_->shutdown();
    md_spi_.reset();
    trader_spi_.reset();

    if (!storage_shutdown_succeeded)
    {
        throw std::runtime_error("Market data Parquet storage failed during shutdown");
    }

    spdlog::info("Cleanup completed, exiting application.");
}

void Application::ensure_flow_directory()
{
    const std::filesystem::path flow_dir = config_->flow_path();
    for (const auto &dir : {flow_dir, flow_dir / "td", flow_dir / "md"})
    {
        if (!std::filesystem::exists(dir))
        {
            std::error_code ec;
            std::filesystem::create_directories(dir, ec);
            if (ec)
            {
                throw std::runtime_error("Failed to create flow directory '" + path_to_utf8_string(dir) +
                                         "': " + ec.message());
            }
#ifndef _WIN32
            std::filesystem::permissions(dir, std::filesystem::perms::owner_all, ec);
#endif
            spdlog::info("Created flow directory: {}", path_to_utf8_string(dir));
        }
        else if (!std::filesystem::is_directory(dir))
        {
            throw std::runtime_error("Flow path exists but is not a directory: " + path_to_utf8_string(dir));
        }
    }
}

bool Application::query_instruments(const std::vector<std::string> &requested)
{
    const auto timeout = std::chrono::seconds(config_->init_timeout());

    {
        const auto deadline = std::chrono::steady_clock::now() + timeout;
        while (!g_shutdown_requested.load(std::memory_order_acquire))
        {
            if (trader_spi_->request_query_instrument("") == 0)
            {
                break;
            }

            const auto now = std::chrono::steady_clock::now();
            if (now >= deadline)
            {
                throw std::runtime_error("Instrument query request timed out");
            }

            const auto remaining = std::chrono::duration_cast<std::chrono::milliseconds>(deadline - now);
            std::this_thread::sleep_for((std::min)(remaining, kInterruptiblePollSlice));
        }
    }

    if (g_shutdown_requested.load(std::memory_order_acquire))
    {
        spdlog::info("Shutdown requested during instrument query");
        return false;
    }

    bool query_completed = false;
    {
        const auto deadline = std::chrono::steady_clock::now() + timeout;
        while (!g_shutdown_requested.load(std::memory_order_acquire))
        {
            const auto now = std::chrono::steady_clock::now();
            if (now >= deadline)
            {
                query_completed = trader_spi_->wait_for_instrument_query_completion(std::chrono::milliseconds::zero());
                break;
            }
            const auto remaining = std::chrono::duration_cast<std::chrono::milliseconds>(deadline - now);
            if (trader_spi_->wait_for_instrument_query_completion((std::min)(remaining, kInterruptiblePollSlice)))
            {
                query_completed = true;
                break;
            }
        }
    }

    if (g_shutdown_requested.load(std::memory_order_acquire))
    {
        spdlog::info("Shutdown requested while waiting for instrument query");
        return false;
    }

    if (!query_completed)
    {
        throw std::runtime_error("Timed out while waiting for full instrument list");
    }
    spdlog::info("Full-market instrument query completed");

    trading_day_ = trader_spi_->get_trading_day();
    if (!is_valid_trading_day(trading_day_))
    {
        throw std::runtime_error(
            std::format("Invalid trading day received from trader front: '{}'", sanitize_for_log(trading_day_)));
    }

    subscribed_instruments_ = trader_spi_->resolve_subscription_instruments(requested, config_->include_options());
    if (subscribed_instruments_.empty())
    {
        throw std::runtime_error("Instrument query returned no subscribable contracts");
    }

    spdlog::info("Resolved {} subscribable instrument(s) for trading day {}", subscribed_instruments_.size(),
                 trading_day_);
    return true;
}

bool Application::subscribe_market_data()
{
    if (subscribed_instruments_.empty())
    {
        throw std::runtime_error("No instrument IDs available for market data subscription");
    }

    // Use mutable char* pointers into subscribed_instruments_ without const_cast
    std::vector<char *> c_strings;
    c_strings.reserve(subscribed_instruments_.size());
    for (auto &id : subscribed_instruments_)
    {
        c_strings.push_back(id.data());
    }

    const auto timeout = std::chrono::seconds(config_->init_timeout());
    {
        const auto deadline = std::chrono::steady_clock::now() + timeout;
        while (!g_shutdown_requested.load(std::memory_order_acquire))
        {
            if (md_spi_->subscribe_market_data(c_strings) == 0)
            {
                break;
            }

            const auto now = std::chrono::steady_clock::now();
            if (now >= deadline)
            {
                throw std::runtime_error("Market data subscription request timed out");
            }

            const auto remaining = std::chrono::duration_cast<std::chrono::milliseconds>(deadline - now);
            std::this_thread::sleep_for((std::min)(remaining, kInterruptiblePollSlice));
        }
    }

    if (g_shutdown_requested.load(std::memory_order_acquire))
    {
        spdlog::info("Shutdown requested during market data subscription");
        return false;
    }

    bool completed = false;
    {
        const auto wait_deadline = std::chrono::steady_clock::now() + timeout;
        while (!g_shutdown_requested.load(std::memory_order_acquire))
        {
            const auto now = std::chrono::steady_clock::now();
            if (now >= wait_deadline)
            {
                completed = md_spi_->wait_for_subscription_completion(std::chrono::milliseconds::zero());
                break;
            }
            const auto remaining = std::chrono::duration_cast<std::chrono::milliseconds>(wait_deadline - now);
            if (md_spi_->wait_for_subscription_completion((std::min)(remaining, kInterruptiblePollSlice)))
            {
                completed = true;
                break;
            }
        }
    }

    if (g_shutdown_requested.load(std::memory_order_acquire))
    {
        spdlog::info("Shutdown requested while waiting for market data subscription responses");
        return false;
    }

    const auto result = md_spi_->subscription_result();
    if (!completed && !result.completed)
    {
        throw std::runtime_error(std::format(
            "Timed out while waiting for market data subscription responses: expected={}, succeeded={}, failed={}, "
            "missing={}",
            result.expected, result.succeeded, result.failed, result.missing));
    }

    if (!result.successful())
    {
        throw std::runtime_error(
            std::format("Market data subscription incomplete: expected={}, succeeded={}, failed={}, missing={}",
                        result.expected, result.succeeded, result.failed, result.missing));
    }

    spdlog::info("Confirmed market data subscriptions: {} instruments", result.succeeded);
    return true;
}

WaitStatus Application::wait_for_initialization(
    const std::function<InitializationResult(std::chrono::milliseconds)> &wait_for_result, std::string_view operation)
{
    const auto timeout = std::chrono::seconds(config_->init_timeout());
    const auto start_time = std::chrono::steady_clock::now();
    const auto deadline = start_time + timeout;

    spdlog::info("Waiting for {} to complete (timeout: {}s)...", operation, timeout.count());

    while (!g_shutdown_requested.load(std::memory_order_acquire))
    {
        const auto now = std::chrono::steady_clock::now();
        if (now >= deadline)
        {
            const auto elapsed = now - start_time;
            spdlog::error("{} timed out after {}s, service may be unavailable", operation,
                          std::chrono::duration_cast<std::chrono::seconds>(elapsed).count());
            return WaitStatus::Timeout;
        }

        const auto remaining = std::chrono::duration_cast<std::chrono::milliseconds>(deadline - now);
        const auto wait_slice = (std::min)(remaining, kInterruptiblePollSlice);
        const auto result = wait_for_result(wait_slice);
        if (result.ready())
        {
            const auto elapsed = std::chrono::steady_clock::now() - start_time;
            spdlog::info("{} completed successfully (took {:.2f}s)", operation,
                         std::chrono::duration<double>(elapsed).count());
            return WaitStatus::Success;
        }
        if (result.failed())
        {
            spdlog::error("{} failed (error {}): {}", operation, result.error_code, result.message);
            return WaitStatus::Failed;
        }
    }

    spdlog::info("Shutdown requested during {}", operation);
    return WaitStatus::Interrupted;
}

bool Application::init_trader_with_retry()
{
    const auto &servers = config_->front_servers();
    const auto td_flow_dir = config_->flow_path() / "td";

    for (size_t i = 0; i < servers.size(); ++i)
    {
        if (g_shutdown_requested.load(std::memory_order_acquire))
        {
            spdlog::info("Shutdown requested, stopping trader initialization");
            return false;
        }

        const auto &server = servers[i];
        spdlog::info("Attempting to initialize trader with server {}/{}: {}", i + 1, servers.size(), server.td_url());

        try
        {
            trader_spi_ = std::make_unique<TraderSpi>(server, td_flow_dir);
            trader_spi_->init();

            auto status = wait_for_initialization(
                [this](std::chrono::milliseconds timeout) { return trader_spi_->wait_for_initialization(timeout); },
                std::format("trader initialization (server {})", i + 1));

            if (status == WaitStatus::Success)
            {
                spdlog::info("Trader initialized successfully with server {}: {}", i + 1, server.td_url());
                return true;
            }
            if (status == WaitStatus::Interrupted)
            {
                return false;
            }

            spdlog::warn("Trader initialization failed with server {}: {}, trying next server...", i + 1,
                         server.td_url());
            trader_spi_.reset();
        }
        catch (const std::exception &e)
        {
            spdlog::error("Exception during trader initialization with server {}: {}", i + 1, e.what());
            trader_spi_.reset();
        }
    }

    return false;
}

bool Application::init_md_with_retry()
{
    const auto &servers = config_->front_servers();
    const auto md_flow_dir = config_->flow_path() / "md";

    for (size_t i = 0; i < servers.size(); ++i)
    {
        if (g_shutdown_requested.load(std::memory_order_acquire))
        {
            spdlog::info("Shutdown requested, stopping market data initialization");
            return false;
        }

        const auto &server = servers[i];
        spdlog::info("Attempting to initialize market data with server {}/{}: {}", i + 1, servers.size(),
                     server.md_url());

        try
        {
            md_spi_ = std::make_unique<MdSpi>(server, *config_, md_flow_dir);
            md_spi_->init();

            auto status = wait_for_initialization(
                [this](std::chrono::milliseconds timeout) { return md_spi_->wait_for_initialization(timeout); },
                std::format("market data initialization (server {})", i + 1));

            if (status == WaitStatus::Success)
            {
                spdlog::info("Market data initialized successfully with server {}: {}", i + 1, server.md_url());
                return true;
            }
            if (status == WaitStatus::Interrupted)
            {
                return false;
            }

            spdlog::warn("Market data initialization failed with server {}: {}, trying next server...", i + 1,
                         server.md_url());
            md_spi_.reset();
        }
        catch (const std::exception &e)
        {
            spdlog::error("Exception during market data initialization with server {}: {}", i + 1, e.what());
            md_spi_.reset();
        }
    }

    return false;
}

} // namespace cfmdc
