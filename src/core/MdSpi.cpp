#include "cfmdc/core/MdSpi.h"

#include <algorithm>
#include <chrono>
#include <format>
#include <string>

#include "cfmdc/utils/Constants.h"

namespace cfmdc
{

MdSpi::MdSpi(const FrontServer &server, const Config &config, const std::filesystem::path &flow_path)
    : md_api_(path_to_utf8_string(flow_path)), server_(server), config_(config),
      reconnect_tracker_(std::chrono::seconds(config.disconnect_timeout()))
{
    // MdSpi never performs ReqAuthenticate; scrub AuthCode immediately from its session copy.
    server_.clear_auth_code();

    md_api_->RegisterSpi(this);
    std::string front_url = server_.md_url();
    md_api_->RegisterFront(front_url.data());

    spdlog::info("MdSpi initialized with front: {}, flow path: {}, disconnect_timeout: {}s, ctp_version: {}",
                 server_.md_url(), path_to_utf8_string(flow_path), config_.disconnect_timeout(),
                 CThostFtdcMdApi::GetApiVersion());
}

MdSpi::~MdSpi()
{
    spdlog::info("MdSpi destructor called - releasing API and stopping async storage...");
    if (!shutdown())
    {
        spdlog::critical("Market data Parquet storage did not shut down cleanly");
    }
}

void MdSpi::init()
{
    md_api_->Init();
}

int MdSpi::send_batched_subscribe(std::span<char *> instruments)
{
    for (size_t offset = 0; offset < instruments.size(); offset += MAX_SUBSCRIBE_BATCH_SIZE)
    {
        const size_t batch_len = (std::min)(MAX_SUBSCRIBE_BATCH_SIZE, instruments.size() - offset);
        const int rt = md_api_->SubscribeMarketData(instruments.data() + offset, static_cast<int>(batch_len));
        if (rt != 0)
        {
            return rt;
        }
    }
    return 0;
}

int MdSpi::subscribe_market_data(std::span<char *> instrument_ids)
{
    if (instrument_ids.empty())
    {
        spdlog::error("SubscribeMarketData called with empty instrument list");
        return -1;
    }
    subscription_tracker_.begin(instrument_ids);
    const int rt = send_batched_subscribe(instrument_ids);
    if (rt == 0)
    {
        subscription_tracker_.mark_request_sent(instrument_ids);
    }
    return rt;
}

int MdSpi::send_resubscribe_request(std::span<char *> instruments, size_t attempt)
{
    if (!md_api_ || shutdown_started_.load(std::memory_order_acquire))
    {
        return -1;
    }

    const int rt = send_batched_subscribe(instruments);
    if (rt == 0)
    {
        spdlog::info("Re-subscribed {} instruments after front reconnection (attempt {}/{})", instruments.size(),
                     attempt, SubscriptionTracker::kDefaultResubscribeAttempts);
    }
    else
    {
        spdlog::warn("Failed to re-subscribe {} instruments on attempt {}/{} (error code: {})", instruments.size(),
                     attempt, SubscriptionTracker::kDefaultResubscribeAttempts, rt);
    }
    return rt;
}

void MdSpi::resubscribe_market_data()
{
    (void)subscription_tracker_.begin_reconnect_resubscribe([this](std::span<char *> instruments, size_t attempt) {
        return send_resubscribe_request(instruments, attempt);
    });
}

SubscriptionTracker::Result MdSpi::subscription_result() const
{
    return subscription_tracker_.result();
}

void MdSpi::set_trading_day_and_action_days(const std::string &trading_day, const std::string &base_action_day,
                                            const std::string &next_action_day, const std::string &startup_time_hms)
{
    trading_day_ = trading_day;
    action_day_base_ = base_action_day;
    action_day_next_ = next_action_day;

    spdlog::info("MdSpi configured with TradingDay: {}, BaseActionDay: {}, NextActionDay: {}", trading_day_,
                 action_day_base_, action_day_next_);

    const auto parquet_path = config_.parquet_path(trading_day_);
    spdlog::info("Resolved Parquet storage path: {}", path_to_utf8_string(parquet_path));

    file_manager_.store(nullptr, std::memory_order_release);
    AsyncFileManager::Options file_manager_options;
    file_manager_options.worker_core = config_.worker_thread_core();
    file_manager_options.parquet_row_group_size = config_.parquet_row_group_size();
    file_manager_options.filter_update_time = config_.filter_update_time();

    async_file_manager_ = std::make_unique<AsyncFileManager>(parquet_path, trading_day_, action_day_base_,
                                                             action_day_next_, startup_time_hms, file_manager_options);
    file_manager_.store(async_file_manager_.get(), std::memory_order_release);
}

void MdSpi::check_pipeline_health()
{
    const auto now = std::chrono::steady_clock::now();

    if (auto *file_manager = file_manager_.load(std::memory_order_acquire))
    {
        const auto stats = file_manager->get_statistics();
        if (stats.dropped_records > last_reported_dropped_)
        {
            if (!last_drop_warning_time_.has_value() || now - *last_drop_warning_time_ >= std::chrono::seconds(1))
            {
                const size_t newly_dropped = stats.dropped_records - last_reported_dropped_;
                spdlog::warn("Market data ingestion queue full: {} record(s) dropped since last report "
                             "(total dropped: {}, queue depth: {})",
                             newly_dropped, stats.dropped_records, stats.queue_size);
                last_reported_dropped_ = stats.dropped_records;
                last_drop_warning_time_ = now;
            }
        }
    }

    const bool stopping = shutdown_started_.load(std::memory_order_acquire) || !md_api_;

    if (reconnect_tracker_.poll_timeout(stopping, now) && !disconnect_timeout_logged_)
    {
        disconnect_timeout_logged_ = true;
        spdlog::critical("Market data front ({}) remained disconnected/unauthenticated for >= {}s; "
                         "flushing Parquet storage and exiting for supervisor failover",
                         server_.md_url(), reconnect_tracker_.timeout().count());
    }

    const auto prev_state = subscription_tracker_.resubscribe_state();
    const size_t prev_attempt = subscription_tracker_.resubscribe_attempt();
    const auto state = subscription_tracker_.poll_resubscribe(
        [this](std::span<char *> instruments, size_t attempt) {
            return send_resubscribe_request(instruments, attempt);
        },
        stopping, now);

    if (prev_state == SubscriptionTracker::ResubscribeState::WaitingResponse &&
        state == SubscriptionTracker::ResubscribeState::WaitingRetry)
    {
        spdlog::warn("Market data re-subscription attempt {}/{} did not complete cleanly within deadline; "
                     "scheduling retry",
                     prev_attempt, SubscriptionTracker::kDefaultResubscribeAttempts);
    }

    if (state == SubscriptionTracker::ResubscribeState::Failed && !resubscribe_failure_logged_)
    {
        resubscribe_failure_logged_ = true;
        spdlog::critical("Exhausted all {} attempts to re-subscribe instruments after reconnection; "
                         "marking market data pipeline as failed",
                         SubscriptionTracker::kDefaultResubscribeAttempts);
    }
}

void MdSpi::log_statistics() const
{
    auto *file_manager = file_manager_.load(std::memory_order_acquire);
    if (!file_manager)
    {
        return;
    }

    const auto stats = file_manager->get_statistics();
    spdlog::info("Market data pipeline: stored={}, queue={}, dropped={}, filtered={}, invalid={}, write_failures={}",
                 stats.total_records, stats.queue_size, stats.dropped_records, stats.filtered_records,
                 stats.invalid_records, stats.write_failures);
    if (stats.total_records == 0 && stats.filtered_records > 0)
    {
        spdlog::warn("All {} received market data record(s) were filtered out by the UpdateTime policy; "
                     "0 records stored",
                     stats.filtered_records);
    }
}

bool MdSpi::has_fatal_pipeline_error() const noexcept
{
    if (reconnect_tracker_.has_timed_out() || subscription_tracker_.has_resubscription_failure())
    {
        return true;
    }
    auto *file_manager = file_manager_.load(std::memory_order_acquire);
    return file_manager && file_manager->has_fatal_error();
}

bool MdSpi::shutdown()
{
    if (shutdown_started_.exchange(true, std::memory_order_acq_rel))
    {
        return storage_shutdown_succeeded_.load(std::memory_order_acquire);
    }

    // Release the API first so callbacks cannot race with queue teardown.
    md_api_.reset();
    server_.clear_secrets();
    file_manager_.store(nullptr, std::memory_order_release);

    bool storage_ok = true;
    if (async_file_manager_)
    {
        async_file_manager_->stop();
        const bool flushed = async_file_manager_->flush_all();
        const bool closed = async_file_manager_->close_all();
        storage_ok = flushed && closed && !async_file_manager_->has_fatal_error();
    }
    storage_shutdown_succeeded_.store(storage_ok, std::memory_order_release);
    return storage_ok;
}

void MdSpi::OnFrontConnected()
{
    spdlog::info("Market data front connection established ({})", server_.md_url());

    CThostFtdcReqUserLoginField login_req{};
    safe_strcpy(login_req.BrokerID, server_.broker_id());
    safe_strcpy(login_req.UserID, server_.user_id());
    safe_strcpy(login_req.Password, server_.password());

    const int rt = md_api_->ReqUserLogin(&login_req, DEFAULT_REQUEST_ID);
    secure_zero_memory(&login_req, sizeof(login_req));

    if (rt == 0)
    {
        spdlog::info("Market data login request sent successfully");
    }
    else
    {
        spdlog::error("Failed to send market data login request, error code: {}", rt);
        if (!initialization_tracker_.mark_failed(rt, std::format("Failed to send market data login request ({})", rt)))
        {
            reconnect_tracker_.on_login_failed();
        }
    }
}

void MdSpi::OnRspUserLogin(CThostFtdcRspUserLoginField *pRspUserLogin, CThostFtdcRspInfoField *pRspInfo,
                           int /*nRequestID*/, bool /*bIsLast*/)
{
    auto error = check_response(pRspInfo);
    if (!error.is_error())
    {
        if (!pRspUserLogin)
        {
            spdlog::error("Market data login response succeeded but payload is null");
            if (!initialization_tracker_.mark_failed(-1, "Market data login response payload is null"))
            {
                reconnect_tracker_.on_login_failed();
            }
            return;
        }

        const std::string_view trading_day = bounded_sv(pRspUserLogin->TradingDay);
        const std::string_view login_time = bounded_sv(pRspUserLogin->LoginTime);
        const std::string_view broker_id = bounded_sv(pRspUserLogin->BrokerID);
        const std::string_view user_id = bounded_sv(pRspUserLogin->UserID);

        spdlog::info("Market data login succeeded: trading_day={}, login_time={}, broker={}, account={}",
                     sanitize_for_log(trading_day), sanitize_for_log(login_time), sanitize_for_log(broker_id),
                     sanitize_for_log(user_id));

        if (initialization_tracker_.mark_ready())
        {
            reconnect_tracker_.arm();
        }
        else
        {
            if (const auto outage = reconnect_tracker_.on_login_succeeded())
            {
                spdlog::info("Market data session recovered after {:.2f}s disconnect",
                             std::chrono::duration<double>(*outage).count());
            }
            resubscribe_market_data();
        }
    }
    else
    {
        spdlog::error("Market data login error - ErrorID: {}, ErrorMsg: {}", error.error_id(), error.error_msg());
        if (!initialization_tracker_.mark_failed(error.error_id(),
                                                 std::format("Market data login failed: {}", error.error_msg())))
        {
            reconnect_tracker_.on_login_failed();
        }
    }
}

void MdSpi::OnRspError(CThostFtdcRspInfoField *pRspInfo, int nRequestID, bool /*bIsLast*/)
{
    auto error = check_response(pRspInfo);
    if (error.is_error())
    {
        spdlog::error("Market data API error (request {}) - ErrorID: {}, ErrorMsg: {}", nRequestID, error.error_id(),
                      error.error_msg());
    }
}

void MdSpi::OnRspSubMarketData(CThostFtdcSpecificInstrumentField *pSpecificInstrument, CThostFtdcRspInfoField *pRspInfo,
                               int /*nRequestID*/, bool bIsLast)
{
    auto error = check_response(pRspInfo);
    const std::string_view instrument_id =
        pSpecificInstrument ? bounded_sv(pSpecificInstrument->InstrumentID) : std::string_view{};
    subscription_tracker_.record(instrument_id, !error.is_error(), bIsLast);

    if (!error.is_error())
    {
        if (pSpecificInstrument)
        {
            spdlog::debug("Instrument {} subscribed successfully", sanitize_for_log(instrument_id));
        }
        else if (!bIsLast)
        {
            spdlog::warn("Subscription callback succeeded without instrument payload");
        }
    }
    else
    {
        spdlog::error("Subscription error for {} - ErrorID: {}, ErrorMsg: {}",
                      instrument_id.empty() ? "<unknown>" : sanitize_for_log(instrument_id), error.error_id(),
                      error.error_msg());
    }
}

void MdSpi::OnFrontDisconnected(int nReason)
{
    reconnect_tracker_.on_disconnected();
    subscription_tracker_.on_disconnected();
    spdlog::warn("Market data front disconnected, reason: {:#x} (API will auto-reconnect; timeout={}s)", nReason,
                 reconnect_tracker_.timeout().count());
}

void MdSpi::OnHeartBeatWarning(int nTimeLapse)
{
    spdlog::warn("Market data heartbeat warning, {}s since last message", nTimeLapse);
}

void MdSpi::OnRtnDepthMarketData(CThostFtdcDepthMarketDataField *pDepthMarketData)
{
    auto *file_manager = file_manager_.load(std::memory_order_acquire);
    if (pDepthMarketData && file_manager)
    {
        // Zero-intermediate-copy hot path: populates MarketTick directly inside the SPSC ring-buffer slot.
        (void)file_manager->write_market_data_async(*pDepthMarketData);
    }
}

} // namespace cfmdc
