#include "cfmdc/utils/FileManager.h"

#include <spdlog/spdlog.h>

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <format>

#include "cfmdc/utils/Error.h"
#include "cfmdc/utils/Helpers.h"
#include "cfmdc/utils/MarketDataTimePolicy.h"

namespace cfmdc
{

namespace
{

/// @brief Time-budgeted adaptive backoff (spin -> yield -> jittered sleep) for worker polling loops
class AdaptiveBackoff
{
  public:
    using clock = std::chrono::steady_clock;

    static constexpr auto kSpinBudget = std::chrono::microseconds(8);
    static constexpr auto kYieldBudget = std::chrono::microseconds(80);
    static constexpr auto kSleepMin = std::chrono::microseconds(50);
    static constexpr auto kSleepMax = std::chrono::microseconds(2000);
    static constexpr int kJitterPercent = 10;

    AdaptiveBackoff() noexcept
    {
        reset(clock::now());
    }

    void reset(clock::time_point now = clock::now()) noexcept
    {
        spin_deadline_ = now + kSpinBudget;
        yield_deadline_ = spin_deadline_ + kYieldBudget;
        sleep_duration_ = kSleepMin;
    }

    void wait_once(clock::time_point now = clock::now()) noexcept
    {
        if (now < spin_deadline_)
        {
            cpu_relax();
            return;
        }
        if (now < yield_deadline_)
        {
            std::this_thread::yield();
            return;
        }
        std::this_thread::sleep_for(jittered_sleep(sleep_duration_));
        sleep_duration_ = (std::min)(sleep_duration_ * 2, kSleepMax);
    }

  private:
    std::chrono::microseconds jittered_sleep(std::chrono::microseconds base) noexcept
    {
        jitter_state_ = jitter_state_ * 1664525u + 1013904223u;
        const int jitter = static_cast<int>(jitter_state_ % (2 * kJitterPercent + 1)) - kJitterPercent;
        const auto delta = std::chrono::microseconds(static_cast<int64_t>(base.count()) * jitter / 100);
        const auto adjusted = base + delta;
        return adjusted < std::chrono::microseconds(1) ? std::chrono::microseconds(1) : adjusted;
    }

    clock::time_point spin_deadline_{};
    clock::time_point yield_deadline_{};
    std::chrono::microseconds sleep_duration_{kSleepMin};
    std::uint32_t jitter_state_{0x9e3779b9u};
};

} // namespace

AsyncFileManager::AsyncFileManager(const std::filesystem::path &parquet_path, const std::string &trading_day,
                                   const std::string &base_action_day, const std::string &next_action_day,
                                   const std::string &startup_time_hms, Options options)
    : parquet_path_(parquet_path), trading_day_(trading_day), action_day_base_(base_action_day),
      action_day_next_(next_action_day), filter_update_time_(options.filter_update_time),
      queue_(std::make_unique<MarketDataQueue>())
{
    if (!is_valid_trading_day(trading_day_))
    {
        throw FileException(std::format("Invalid trading day '{}': expected 8 digits (YYYYMMDD)", trading_day_));
    }
    if (!is_valid_trading_day(action_day_base_))
    {
        throw FileException(
            std::format("Invalid base action day '{}': expected 8 digits (YYYYMMDD)", action_day_base_));
    }
    if (!is_valid_trading_day(action_day_next_))
    {
        throw FileException(
            std::format("Invalid next action day '{}': expected 8 digits (YYYYMMDD)", action_day_next_));
    }

    startup_time_hms_ = startup_time_hms.empty() ? std::string("00:00:00") : startup_time_hms;
    startup_window_ = market_data_time::classify_startup_window(startup_time_hms_);

    ParquetMarketDataWriter::Config parquet_cfg;
    parquet_cfg.compression = "zstd";
    parquet_cfg.compression_level = 3;
    parquet_cfg.row_group_size = (std::max)(size_t{1}, options.parquet_row_group_size);

    parquet_writer_ = std::make_unique<ParquetBatchWriter>(parquet_path_, trading_day_, parquet_cfg);

    spdlog::info("AsyncFileManager initialized: parquet_path={}, trading_day={}, base_action_day={}, "
                 "next_action_day={}, row_group_size={}",
                 path_to_utf8_string(parquet_path_), trading_day_, action_day_base_, action_day_next_,
                 parquet_cfg.row_group_size);

    spdlog::info("AsyncFileManager UpdateTime filter: enabled={}, startup_time={}, window={}", filter_update_time_,
                 startup_time_hms_, market_data_time::to_string(startup_window_));

    worker_thread_ = std::jthread([this](std::stop_token st) { worker_loop(st); });

    const int resolved_core = resolve_worker_core(options.worker_core);
    if (options.worker_core >= 0 && resolved_core < 0)
    {
        spdlog::warn("Configured worker core ({}) is unavailable in current process affinity; affinity disabled",
                     options.worker_core);
    }
    else if (resolved_core >= 0)
    {
        if (set_thread_affinity(worker_thread_, resolved_core))
        {
            spdlog::info("Parquet worker thread pinned to CPU core: {} (mode: {})", resolved_core,
                         options.worker_core == -2 ? "auto" : "manual");
        }
        else
        {
            spdlog::warn("Failed to pin Parquet worker thread to CPU core: {}", resolved_core);
        }
    }
}

AsyncFileManager::~AsyncFileManager()
{
    stop();
    (void)close_all();
}

bool AsyncFileManager::write_market_data_async(const MarketTick &tick)
{
    return queue_->try_enqueue(tick);
}

bool AsyncFileManager::write_market_data_async(const CThostFtdcDepthMarketDataField &raw)
{
    return queue_->try_emplace([&raw](MarketTick &slot) noexcept { MarketTick::populate_from_ctp(slot, raw); });
}

bool AsyncFileManager::process_market_data(MarketTick &tick)
{
    if (!is_safe_instrument_id(bounded_sv(tick.instrument_id)) || !is_safe_exchange_id(bounded_sv(tick.exchange_id)))
    {
        invalid_records_.fetch_add(1, std::memory_order_relaxed);
        return false;
    }

    const std::string_view update_time = bounded_sv(tick.update_time);
    const bool time_accepted = filter_update_time_
                                   ? market_data_time::should_store_by_update_time(startup_window_, update_time)
                                   : market_data_time::is_valid_hhmmss(update_time);
    if (!time_accepted)
    {
        filtered_records_.fetch_add(1, std::memory_order_relaxed);
        return false;
    }

    // Override TradingDay with the authoritative value from TraderSpi
    safe_strcpy(tick.trading_day, trading_day_);

    // Normalize ActionDay based on UpdateTime
    if (market_data_time::should_use_next_action_day(update_time))
    {
        safe_strcpy(tick.action_day, action_day_next_);
    }
    else
    {
        safe_strcpy(tick.action_day, action_day_base_);
    }

    return true;
}

void AsyncFileManager::mark_write_failure(std::string_view operation, std::string_view instrument_id)
{
    const auto failures = write_failures_.fetch_add(1, std::memory_order_relaxed) + 1;
    fatal_error_.store(true, std::memory_order_release);

    if (instrument_id.empty())
    {
        spdlog::critical("Market data storage {} failed (total failures: {}); stopping pipeline", operation, failures);
    }
    else
    {
        spdlog::critical("Market data storage {} failed for {} (total failures: {}); stopping pipeline", operation,
                         instrument_id, failures);
    }
}

void AsyncFileManager::stop()
{
    worker_thread_.request_stop();
    if (worker_thread_.joinable())
    {
        worker_thread_.join();
    }
}

bool AsyncFileManager::close_all()
{
    if (parquet_writer_ && !parquet_writer_->close_all())
    {
        mark_write_failure("Parquet close");
        return false;
    }
    return true;
}

bool AsyncFileManager::flush_all()
{
    if (parquet_writer_ && !parquet_writer_->flush())
    {
        mark_write_failure("Parquet flush");
        return false;
    }
    return true;
}

AsyncFileManager::Statistics AsyncFileManager::get_statistics() const noexcept
{
    Statistics stats;
    stats.total_records = stored_records_.load(std::memory_order_relaxed);
    stats.queue_size = queue_->size();
    stats.dropped_records = queue_->overflow_count();
    stats.filtered_records = filtered_records_.load(std::memory_order_relaxed);
    stats.invalid_records = invalid_records_.load(std::memory_order_relaxed);
    stats.write_failures = write_failures_.load(std::memory_order_relaxed);
    return stats;
}

void AsyncFileManager::worker_loop(std::stop_token st)
{
    set_current_thread_name("cfmdc-parquet");

    constexpr size_t kBatchSize = 64;
    AdaptiveBackoff backoff;

    auto process_and_write = [this](MarketTick &slot) {
        if (!process_market_data(slot))
        {
            return true;
        }
        if (fatal_error_.load(std::memory_order_acquire))
        {
            return false;
        }
        if (!parquet_writer_->write(slot))
        {
            mark_write_failure("Parquet write", bounded_sv(slot.instrument_id));
            return false;
        }
        stored_records_.fetch_add(1, std::memory_order_relaxed);
        return true;
    };

    while (!st.stop_requested() && !fatal_error_.load(std::memory_order_acquire))
    {
        size_t count = 0;
        while (count < kBatchSize)
        {
            auto *slot = queue_->front();
            if (!slot)
            {
                break;
            }
            const bool ok = process_and_write(*slot);
            queue_->pop();
            if (!ok)
            {
                return;
            }
            ++count;
        }

        if (count > 0)
        {
            backoff.reset();
            continue;
        }

        backoff.wait_once();
    }

    if (fatal_error_.load(std::memory_order_acquire))
    {
        return;
    }

    // Drain remaining ticks cleanly on shutdown before Parquet footer is written
    while (auto *slot = queue_->front())
    {
        const bool ok = process_and_write(*slot);
        queue_->pop();
        if (!ok)
        {
            return;
        }
    }
}

} // namespace cfmdc
