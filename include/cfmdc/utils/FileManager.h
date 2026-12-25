#pragma once

#include <atomic>
#include <cstddef>
#include <filesystem>
#include <memory>
#include <string>
#include <string_view>
#include <thread>

#include "ThostFtdcUserApiStruct.h"
#include "cfmdc/types/MarketTick.h"
#include "cfmdc/utils/LockFreeQueue.h"
#include "cfmdc/utils/MarketDataTimePolicy.h"
#include "cfmdc/utils/ParquetWriter.h"

namespace cfmdc
{

/// @brief High-performance async Parquet storage manager for market data
/// @details Uses a single large lock-free SPSC ring buffer and a dedicated background worker
///          thread for validation, UpdateTime filtering, date normalization, and Parquet output.
/// @thread_safety Thread-safe for single producer (CTP callback thread) + observer threads.
class AsyncFileManager
{
  public:
    struct Options
    {
        int worker_core;
        size_t parquet_row_group_size;
        bool filter_update_time;

        constexpr Options() noexcept : worker_core(-1), parquet_row_group_size(200000), filter_update_time(true)
        {
        }
    };

    /// @brief Constructor
    /// @param parquet_path Output directory for Parquet file
    /// @param trading_day Authoritative trading day (YYYYMMDD)
    /// @param base_action_day Startup physical date (YYYYMMDD)
    /// @param next_action_day Next physical date (YYYYMMDD)
    /// @param startup_time_hms China Standard Time startup timestamp (HH:MM:SS)
    /// @param options Worker affinity, row-group size, and filtering options
    explicit AsyncFileManager(const std::filesystem::path &parquet_path, const std::string &trading_day,
                              const std::string &base_action_day, const std::string &next_action_day,
                              const std::string &startup_time_hms, Options options = {});

    /// @brief Destructor
    ~AsyncFileManager();

    // Non-copyable and non-movable due to std::atomic members in queue
    AsyncFileManager(const AsyncFileManager &) = delete;
    AsyncFileManager &operator=(const AsyncFileManager &) = delete;
    AsyncFileManager(AsyncFileManager &&) = delete;
    AsyncFileManager &operator=(AsyncFileManager &&) = delete;

    /// @brief Async write compact market tick (lock-free)
    /// @param tick Market tick to write
    /// @return true if enqueued successfully, false if queue is full
    bool write_market_data_async(const MarketTick &tick);

    /// @brief Async write raw CTP market data in-place into ring-buffer slot (zero intermediate copy)
    /// @param raw Raw CTP market data to write
    /// @return true if enqueued successfully, false if queue is full
    bool write_market_data_async(const CThostFtdcDepthMarketDataField &raw);

    /// @brief Stop and join the worker thread after draining queued records
    void stop();

    /// @brief Flush and close the Parquet file (writes Parquet footer)
    /// @return true if Parquet writer closed cleanly
    bool close_all();

    /// @brief Flush buffered rows into a Parquet row group
    /// @return true if flushed cleanly
    bool flush_all();

    /// @brief Check whether the pipeline stopped because storage failed
    bool has_fatal_error() const noexcept
    {
        return fatal_error_.load(std::memory_order_acquire);
    }

    /// @brief Pipeline statistics (all fields safe to read from any thread)
    struct Statistics
    {
        size_t total_records{0};    ///< Records accepted by the Parquet writer
        size_t queue_size{0};       ///< Current ingestion queue depth
        size_t dropped_records{0};  ///< Records dropped because the ingestion queue was full
        size_t filtered_records{0}; ///< Records filtered out by UpdateTime policy
        size_t invalid_records{0};  ///< Records rejected due to invalid instrument/exchange ID
        size_t write_failures{0};   ///< Writer-level failures
    };
    Statistics get_statistics() const noexcept;

  private:
    void worker_loop(std::stop_token st);
    bool process_market_data(MarketTick &tick);
    void mark_write_failure(std::string_view operation, std::string_view instrument_id = {});

    std::filesystem::path parquet_path_;
    std::string trading_day_;
    std::string action_day_base_;
    std::string action_day_next_;
    std::string startup_time_hms_;
    market_data_time::StartupWindow startup_window_{market_data_time::StartupWindow::Day};
    bool filter_update_time_{true};

    std::unique_ptr<ParquetBatchWriter> parquet_writer_;

    // 65536 slots (~24 MiB) absorb multi-second full-market + options bursts during row-group compression.
    static constexpr size_t LOCKFREE_QUEUE_SIZE = 65536;
    using MarketDataQueue = LockFreeQueue<MarketTick, LOCKFREE_QUEUE_SIZE>;
    std::unique_ptr<MarketDataQueue> queue_;

    std::jthread worker_thread_;

    std::atomic<size_t> stored_records_{0};
    std::atomic<size_t> filtered_records_{0};
    std::atomic<size_t> invalid_records_{0};
    std::atomic<size_t> write_failures_{0};
    std::atomic<bool> fatal_error_{false};
};

} // namespace cfmdc
