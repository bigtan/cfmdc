#pragma once

#include <spdlog/spdlog.h>

#include <atomic>
#include <chrono>
#include <cstddef>
#include <filesystem>
#include <memory>
#include <optional>
#include <span>
#include <string>

#include "cfmdc/config/Config.h"
#include "cfmdc/core/InitializationTracker.h"
#include "cfmdc/core/ReconnectTracker.h"
#include "cfmdc/core/SubscriptionTracker.h"
#include "cfmdc/types/FrontServer.h"
#include "cfmdc/utils/ApiWrapper.h"
#include "cfmdc/utils/FileManager.h"
#include "cfmdc/utils/Helpers.h"

namespace cfmdc
{

/// @brief CTP Market Data SPI implementation
/// @details Handles market data callbacks, reconnect/resubscription health, and async Parquet writing
/// @thread_safety Callbacks may be invoked from CTP's internal network thread.
///                Storage ingestion is async and lock-free.
class MdSpi : public CThostFtdcMdSpi
{
  public:
    /// @brief Constructor
    /// @param server Front server configuration
    /// @param config Configuration object for path and timeout resolution
    /// @param flow_path Path to flow directory for CTP API
    explicit MdSpi(const FrontServer &server, const Config &config, const std::filesystem::path &flow_path);

    /// @brief Destructor
    virtual ~MdSpi();

    // Disable copy/move - API objects shouldn't be copied
    MdSpi(const MdSpi &) = delete;
    MdSpi &operator=(const MdSpi &) = delete;
    MdSpi(MdSpi &&) = delete;
    MdSpi &operator=(MdSpi &&) = delete;

    /// @brief Initialize the API
    void init();

    /// @brief Subscribe to market data (automatically chunked into CTP-safe batch sizes)
    /// @param instrument_ids Span of instrument IDs
    /// @return Request result (0 = success)
    int subscribe_market_data(std::span<char *> instrument_ids);

    /// @brief Wait until every requested instrument has a subscription response
    template <typename Rep, typename Period>
    bool wait_for_subscription_completion(std::chrono::duration<Rep, Period> timeout)
    {
        return subscription_tracker_.wait_for_completion(timeout);
    }

    /// @brief Get the aggregate subscription result
    SubscriptionTracker::Result subscription_result() const;

    /// @brief Get the current initialization result
    InitializationResult initialization_result() const
    {
        return initialization_tracker_.result();
    }

    /// @brief Wait for initialization to become ready or fail
    InitializationResult wait_for_initialization(std::chrono::milliseconds timeout)
    {
        return initialization_tracker_.wait_for(timeout);
    }

    /// @brief Set the trading day (from Trader API) and pre-calculated action days
    /// @param trading_day The authoritative trading day
    /// @param base_action_day The startup physical date (YYYYMMDD)
    /// @param next_action_day The next physical date (YYYYMMDD)
    /// @param startup_time_hms China Standard Time startup time HH:MM:SS (used for UpdateTime filtering)
    void set_trading_day_and_action_days(const std::string &trading_day, const std::string &base_action_day,
                                         const std::string &next_action_day, const std::string &startup_time_hms);

    /// @brief Poll pipeline health from the main thread (drops, disconnect timeout, and resubscribe retries)
    void check_pipeline_health();

    /// @brief Log pipeline statistics (records stored, queue depth, drops)
    void log_statistics() const;

    /// @brief Check whether asynchronous storage, reconnect timeout, or re-subscription encountered a fatal error
    bool has_fatal_pipeline_error() const noexcept;

    /// @brief Check whether mid-session front disconnection exceeded DisconnectTimeout
    bool has_disconnect_timeout() const noexcept
    {
        return reconnect_tracker_.has_timed_out();
    }

    /// @brief Stop callbacks and flush/close Parquet storage (writing file footer)
    /// @return true if the storage pipeline flushed and closed without storage errors
    bool shutdown();

    // CTP API callbacks
    void OnFrontConnected() override;
    void OnFrontDisconnected(int nReason) override;
    void OnHeartBeatWarning(int nTimeLapse) override;
    void OnRspError(CThostFtdcRspInfoField *pRspInfo, int nRequestID, bool bIsLast) override;
    void OnRspUserLogin(CThostFtdcRspUserLoginField *pRspUserLogin, CThostFtdcRspInfoField *pRspInfo, int nRequestID,
                        bool bIsLast) override;
    void OnRspSubMarketData(CThostFtdcSpecificInstrumentField *pSpecificInstrument, CThostFtdcRspInfoField *pRspInfo,
                            int nRequestID, bool bIsLast) override;
    void OnRtnDepthMarketData(CThostFtdcDepthMarketDataField *pDepthMarketData) override;

  private:
    int send_batched_subscribe(std::span<char *> instruments);
    int send_resubscribe_request(std::span<char *> instruments, size_t attempt);
    void resubscribe_market_data();

    MdApiWrapper md_api_;
    FrontServer server_;
    const Config &config_;
    std::unique_ptr<AsyncFileManager> async_file_manager_;
    // Pointer published to the CTP callback thread; owned by async_file_manager_.
    std::atomic<AsyncFileManager *> file_manager_{nullptr};

    std::string trading_day_;
    std::string action_day_base_;
    std::string action_day_next_;
    InitializationTracker initialization_tracker_;
    ReconnectTracker reconnect_tracker_;
    SubscriptionTracker subscription_tracker_;
    std::atomic<bool> shutdown_started_{false};
    std::atomic<bool> storage_shutdown_succeeded_{true};

    // Main-thread health check state
    size_t last_reported_dropped_{0};
    std::optional<std::chrono::steady_clock::time_point> last_drop_warning_time_;
    bool resubscribe_failure_logged_{false};
    bool disconnect_timeout_logged_{false};
};

} // namespace cfmdc
