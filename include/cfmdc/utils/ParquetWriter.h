#pragma once

#include <cstddef>
#include <filesystem>
#include <memory>
#include <string>

#include "cfmdc/types/MarketTick.h"

namespace cfmdc
{

/// @brief High-performance Parquet writer for market data
/// @details Uses Apache Arrow/Parquet for columnar storage with compression
/// @thread_safety Not thread-safe. Should be used from single thread or with external synchronization.
class ParquetMarketDataWriter
{
  public:
    /// @brief Configuration for Parquet writer
    struct Config
    {
        std::string compression; ///< Compression: snappy, gzip, zstd, lz4, none
        int compression_level;   ///< Compression level (-1 = default)
        size_t row_group_size;   ///< Rows per row group
        bool use_dictionary;     ///< Use dictionary encoding for strings
        int writer_version;      ///< Parquet version (1 or 2)

        /// @brief Constructor with default values
        Config()
            : compression("zstd"), compression_level(3), row_group_size(200000), use_dictionary(true), writer_version(2)
        {
        }
    };

    /// @brief Create Parquet writer for a target output file
    /// @param file_path Output file path
    /// @param config Writer configuration
    explicit ParquetMarketDataWriter(const std::filesystem::path &file_path, const Config &config = Config{});

    /// @brief Destructor - flushes remaining data and closes file
    ~ParquetMarketDataWriter();

    // Non-copyable, movable
    ParquetMarketDataWriter(const ParquetMarketDataWriter &) = delete;
    ParquetMarketDataWriter &operator=(const ParquetMarketDataWriter &) = delete;
    ParquetMarketDataWriter(ParquetMarketDataWriter &&) = default;
    ParquetMarketDataWriter &operator=(ParquetMarketDataWriter &&) = default;

    /// @brief Write a single market data record
    /// @param tick Market tick data to write
    /// @return true if successful, false otherwise
    bool write(const MarketTick &tick);

    /// @brief Flush buffered data to file as a row group
    /// @return true if buffered rows were flushed successfully
    bool flush();

    /// @brief Flush and close the Parquet file (writes footer metadata)
    bool close();

    /// @brief Get number of records written
    size_t record_count() const noexcept
    {
        return record_count_;
    }

    /// @brief Get file size in bytes
    size_t file_size() const;

  private:
    void initialize_schema();
    void append_to_buffer(const MarketTick &tick);
    void flush_buffer();

    class Impl;
    std::unique_ptr<Impl> impl_;

    Config config_;
    size_t record_count_{0};
    bool closed_{false};
};

/// @brief Session Parquet writer for market data
/// @details Writes all instruments for a session to a timestamped Parquet file
class ParquetBatchWriter
{
  public:
    /// @brief Create session Parquet writer
    /// @param base_path Base directory for Parquet files
    /// @param trading_day Trading day string (YYYYMMDD)
    /// @param config Writer configuration
    explicit ParquetBatchWriter(const std::filesystem::path &base_path, const std::string &trading_day,
                                const ParquetMarketDataWriter::Config &config = ParquetMarketDataWriter::Config{});

    ~ParquetBatchWriter();

    // Non-copyable, movable
    ParquetBatchWriter(const ParquetBatchWriter &) = delete;
    ParquetBatchWriter &operator=(const ParquetBatchWriter &) = delete;
    ParquetBatchWriter(ParquetBatchWriter &&) = default;
    ParquetBatchWriter &operator=(ParquetBatchWriter &&) = default;

    /// @brief Write market data (all instruments to single file)
    /// @param tick Market tick data to write
    /// @return true if successful, false otherwise
    bool write(const MarketTick &tick);

    /// @brief Flush writer
    /// @return true if buffered rows were flushed successfully
    bool flush();

    /// @brief Close writer
    bool close_all();

    /// @brief Get total records written
    size_t total_record_count() const noexcept;

    /// @brief Get number of active writers (1 while open, 0 after close)
    size_t writer_count() const noexcept;

    /// @brief Get path to the active Parquet file
    const std::filesystem::path &file_path() const noexcept
    {
        return current_file_path_;
    }

  private:
    std::filesystem::path base_path_;
    std::string trading_day_;
    ParquetMarketDataWriter::Config config_;
    std::unique_ptr<ParquetMarketDataWriter> writer_;
    std::filesystem::path current_file_path_;
};

} // namespace cfmdc
