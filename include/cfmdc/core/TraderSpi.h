#pragma once

#include <spdlog/spdlog.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <filesystem>
#include <mutex>
#include <shared_mutex>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

#include "cfmdc/core/InitializationTracker.h"
#include "cfmdc/types/FrontServer.h"
#include "cfmdc/utils/ApiWrapper.h"
#include "cfmdc/utils/Helpers.h"

namespace cfmdc
{

/// @brief Pure helper to parse pipe-delimited Application.SubList values
std::vector<std::string> parse_subscription_list_string(std::string_view sub_list);

/// @brief Pure helper to resolve subscription targets against a queried CTP product-class catalog
std::vector<std::string> resolve_catalog_instruments(
    const std::unordered_map<std::string, TThostFtdcProductClassType> &catalog,
    const std::vector<std::string> &requested, bool include_options);

/// @brief CTP Trader SPI implementation
/// @details Handles trader API callbacks for authentication and instrument queries
/// @thread_safety Callbacks may be invoked from different threads.
///                Uses atomic operations and mutexes for shared state.
class TraderSpi : public CThostFtdcTraderSpi
{
  public:
    /// @brief Constructor
    /// @param server Front server configuration
    /// @param flow_path Path to flow directory for CTP API
    explicit TraderSpi(const FrontServer &server, const std::filesystem::path &flow_path);

    /// @brief Destructor
    virtual ~TraderSpi();

    // Disable copy/move - API objects shouldn't be copied
    TraderSpi(const TraderSpi &) = delete;
    TraderSpi &operator=(const TraderSpi &) = delete;
    TraderSpi(TraderSpi &&) = delete;
    TraderSpi &operator=(TraderSpi &&) = delete;

    /// @brief Initialize the API
    void init();

    /// @brief Request to query instrument information
    /// @param instrument_id Instrument ID (empty for all instruments)
    /// @return Request result (0 = success)
    int request_query_instrument(std::string_view instrument_id);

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

    /// @brief Get queried futures instrument IDs (thread-safe, sorted and deduplicated)
    /// @return Vector of futures instrument IDs
    std::vector<std::string> get_instrument_ids() const;

    /// @brief Resolve target subscription instruments against the queried CTP catalog
    /// @param requested Explicitly requested instrument IDs (empty means all eligible market contracts)
    /// @param include_options Include options (Options/SpotOption) when requested is empty
    /// @return Resolved instrument IDs
    /// @throws std::runtime_error if query reported an error or any explicitly requested instrument is missing
    std::vector<std::string> resolve_subscription_instruments(const std::vector<std::string> &requested,
                                                              bool include_options) const;

    /// @brief Get error message recorded during the last instrument query (empty if none)
    std::string instrument_query_error() const
    {
        std::lock_guard lock(instrument_query_mutex_);
        return instrument_query_error_;
    }

    /// @brief Get the current trading day
    /// @return Trading day string (YYYYMMDD)
    std::string get_trading_day() const
    {
        std::shared_lock lock(trading_day_mutex_);
        return trading_day_;
    }

    // CTP API callbacks
    void OnFrontConnected() override;
    void OnFrontDisconnected(int nReason) override;
    void OnHeartBeatWarning(int nTimeLapse) override;
    void OnRspError(CThostFtdcRspInfoField *pRspInfo, int nRequestID, bool bIsLast) override;
    void OnRspAuthenticate(CThostFtdcRspAuthenticateField *pRspAuthenticateField, CThostFtdcRspInfoField *pRspInfo,
                           int nRequestID, bool bIsLast) override;
    void OnRspUserLogin(CThostFtdcRspUserLoginField *pRspUserLogin, CThostFtdcRspInfoField *pRspInfo, int nRequestID,
                        bool bIsLast) override;
    void OnRspUserLogout(CThostFtdcUserLogoutField *pUserLogout, CThostFtdcRspInfoField *pRspInfo, int nRequestID,
                         bool bIsLast) override;
    void OnRspSettlementInfoConfirm(CThostFtdcSettlementInfoConfirmField *pSettlementInfoConfirm,
                                    CThostFtdcRspInfoField *pRspInfo, int nRequestID, bool bIsLast) override;
    void OnRspQryInstrument(CThostFtdcInstrumentField *pInstrument, CThostFtdcRspInfoField *pRspInfo, int nRequestID,
                            bool bIsLast) override;

    /// @brief Wait for current instrument query request to complete
    /// @param timeout Maximum time to wait
    /// @return true if the current query completed before timeout
    template <typename Rep, typename Period>
    bool wait_for_instrument_query_completion(std::chrono::duration<Rep, Period> timeout)
    {
        std::unique_lock lock(instrument_query_mutex_);
        if (!instrument_query_in_flight_)
        {
            return instrument_query_completed_;
        }

        return instrument_query_cv_.wait_for(lock, timeout, [this]() { return instrument_query_completed_; });
    }

  private:
    TraderApiWrapper trader_api_;
    FrontServer server_;

    std::atomic<int> request_id_{0};
    InitializationTracker initialization_tracker_;

    mutable std::shared_mutex instrument_mutex_;
    std::unordered_map<std::string, TThostFtdcProductClassType> instrument_catalog_;
    mutable std::mutex instrument_query_mutex_;
    std::condition_variable instrument_query_cv_;
    bool instrument_query_in_flight_{false};
    bool instrument_query_completed_{false};
    std::string instrument_query_error_;

    mutable std::shared_mutex trading_day_mutex_;
    std::string trading_day_;
};

} // namespace cfmdc
