#include "cfmdc/utils/ParquetWriter.h"

#include <arrow/api.h>
#include <arrow/io/file.h>
#include <parquet/arrow/writer.h>
#include <parquet/exception.h>
#include <spdlog/spdlog.h>

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <format>
#include <stdexcept>
#include <string_view>
#include <vector>

#include "cfmdc/utils/Error.h"
#include "cfmdc/utils/Helpers.h"
#include "cfmdc/utils/TimeUtils.h"

namespace cfmdc
{

namespace
{

inline void check_arrow_status(const arrow::Status &status)
{
    if (!status.ok())
    {
        throw std::runtime_error(status.ToString());
    }
}

inline void append_bounded_string(arrow::StringBuilder &builder, std::string_view sv)
{
    check_arrow_status(builder.Append(sv.data(), static_cast<int32_t>(sv.size())));
}

inline void append_ctp_double_unsafe(arrow::DoubleBuilder &builder, double value) noexcept
{
    if (is_valid_ctp_price(value))
    {
        // Normalize -0.0 to +0.0 for deterministic binary representation
        if (value == 0.0)
        {
            value = 0.0;
        }
        builder.UnsafeAppend(value);
    }
    else
    {
        builder.UnsafeAppendNull();
    }
}

struct RowSortKey
{
    std::string_view instrument_id;
    uint32_t index;
};

} // namespace

// Implementation class to hide Arrow/Parquet details
class ParquetMarketDataWriter::Impl
{
  public:
    std::shared_ptr<arrow::Schema> schema;
    std::shared_ptr<arrow::io::FileOutputStream> outfile;
    std::unique_ptr<parquet::arrow::FileWriter> writer;

    // Buffers for batch writing
    arrow::StringBuilder trading_day_builder;
    arrow::StringBuilder instrument_id_builder;
    arrow::StringBuilder exchange_id_builder;
    arrow::DoubleBuilder last_price_builder;
    arrow::DoubleBuilder pre_settlement_price_builder;
    arrow::DoubleBuilder pre_close_price_builder;
    arrow::DoubleBuilder pre_open_interest_builder;
    arrow::DoubleBuilder open_price_builder;
    arrow::DoubleBuilder highest_price_builder;
    arrow::DoubleBuilder lowest_price_builder;
    arrow::Int32Builder volume_builder;
    arrow::DoubleBuilder turnover_builder;
    arrow::DoubleBuilder open_interest_builder;
    arrow::DoubleBuilder close_price_builder;
    arrow::DoubleBuilder settlement_price_builder;
    arrow::DoubleBuilder upper_limit_price_builder;
    arrow::DoubleBuilder lower_limit_price_builder;
    arrow::DoubleBuilder pre_delta_builder;
    arrow::DoubleBuilder curr_delta_builder;
    arrow::StringBuilder update_time_builder;
    arrow::Int32Builder update_millisec_builder;

    // Bid/Ask arrays (5 levels each)
    arrow::DoubleBuilder bid_price_builders[5];
    arrow::Int32Builder bid_volume_builders[5];
    arrow::DoubleBuilder ask_price_builders[5];
    arrow::Int32Builder ask_volume_builders[5];

    arrow::DoubleBuilder average_price_builder;
    arrow::StringBuilder action_day_builder;

    // Row-group buffer and reusable index-sort buffer
    std::vector<MarketTick> row_buffer;
    std::vector<RowSortKey> sort_keys;

    void reset_all_builders() noexcept
    {
        trading_day_builder.Reset();
        instrument_id_builder.Reset();
        exchange_id_builder.Reset();
        last_price_builder.Reset();
        pre_settlement_price_builder.Reset();
        pre_close_price_builder.Reset();
        pre_open_interest_builder.Reset();
        open_price_builder.Reset();
        highest_price_builder.Reset();
        lowest_price_builder.Reset();
        volume_builder.Reset();
        turnover_builder.Reset();
        open_interest_builder.Reset();
        close_price_builder.Reset();
        settlement_price_builder.Reset();
        upper_limit_price_builder.Reset();
        lower_limit_price_builder.Reset();
        pre_delta_builder.Reset();
        curr_delta_builder.Reset();
        update_time_builder.Reset();
        update_millisec_builder.Reset();
        for (int i = 0; i < 5; ++i)
        {
            bid_price_builders[i].Reset();
            bid_volume_builders[i].Reset();
            ask_price_builders[i].Reset();
            ask_volume_builders[i].Reset();
        }
        average_price_builder.Reset();
        action_day_builder.Reset();
    }
};

ParquetMarketDataWriter::ParquetMarketDataWriter(const std::filesystem::path &file_path, const Config &config)
    : impl_(std::make_unique<Impl>()), config_(config)
{
    try
    {
        const size_t initial_cap = std::max<size_t>(1, config_.row_group_size);
        impl_->row_buffer.reserve(initial_cap);
        impl_->sort_keys.reserve(initial_cap);

        initialize_schema();

        // Arrow expects UTF-8 paths on all platforms including Windows
        const std::string utf8_path = path_to_utf8_string(file_path);
        auto result = arrow::io::FileOutputStream::Open(utf8_path);
        if (!result.ok())
        {
            throw std::runtime_error("Failed to open file: " + result.status().ToString());
        }
        impl_->outfile = *result;

        parquet::WriterProperties::Builder props_builder;
        props_builder.max_row_group_length(static_cast<int64_t>(initial_cap));

        parquet::Compression::type compression_type = parquet::Compression::ZSTD;
        if (config_.compression == "snappy")
        {
            compression_type = parquet::Compression::SNAPPY;
        }
        else if (config_.compression == "gzip")
        {
            compression_type = parquet::Compression::GZIP;
        }
        else if (config_.compression == "zstd")
        {
            compression_type = parquet::Compression::ZSTD;
        }
        else if (config_.compression == "lz4")
        {
            compression_type = parquet::Compression::LZ4;
        }
        else if (config_.compression == "none")
        {
            compression_type = parquet::Compression::UNCOMPRESSED;
        }
        props_builder.compression(compression_type);

        if (config_.compression_level >= 0)
        {
            props_builder.compression_level(config_.compression_level);
        }

        if (config_.use_dictionary)
        {
            props_builder.enable_dictionary();
        }
        else
        {
            props_builder.disable_dictionary();
        }

        props_builder.version(config_.writer_version == 1 ? parquet::ParquetVersion::PARQUET_1_0
                                                          : parquet::ParquetVersion::PARQUET_2_6);

        if (config_.writer_version != 1)
        {
            // Disable dictionary encoding on float64 price/quantity columns and apply BYTE_STREAM_SPLIT
            // so sorted per-instrument ticks compress much smaller and faster without dictionary spill.
            for (const auto &field : impl_->schema->fields())
            {
                if (field->type()->id() == arrow::Type::DOUBLE)
                {
                    props_builder.disable_dictionary(field->name());
                    props_builder.encoding(field->name(), parquet::Encoding::BYTE_STREAM_SPLIT);
                }
            }
        }

        auto props = props_builder.build();
        auto arrow_props = parquet::ArrowWriterProperties::Builder().build();

        auto writer_result = parquet::arrow::FileWriter::Open(*impl_->schema, arrow::default_memory_pool(),
                                                              impl_->outfile, props, arrow_props);
        if (!writer_result.ok())
        {
            throw std::runtime_error("Failed to create Parquet writer: " + writer_result.status().ToString());
        }
        impl_->writer = std::move(*writer_result);

        spdlog::info("Parquet writer created: {}, compression: {}, row_group_size: {}", utf8_path, config_.compression,
                     config_.row_group_size);
    }
    catch (const std::exception &ex)
    {
        spdlog::error("Failed to create Parquet writer: {}", ex.what());
        throw;
    }
}

ParquetMarketDataWriter::~ParquetMarketDataWriter()
{
    if (!close())
    {
        spdlog::critical("Parquet writer did not close cleanly");
    }
}

bool ParquetMarketDataWriter::close()
{
    if (closed_)
    {
        return true;
    }

    bool success = flush();

    if (impl_->writer)
    {
        auto status = impl_->writer->Close();
        if (!status.ok())
        {
            spdlog::error("Failed to close Parquet writer: {}", status.ToString());
            success = false;
        }
        impl_->writer.reset();
    }
    if (impl_->outfile)
    {
        auto status = impl_->outfile->Close();
        if (!status.ok())
        {
            spdlog::error("Failed to close output file: {}", status.ToString());
            success = false;
        }
        impl_->outfile.reset();
    }
    closed_ = true;
    return success;
}

void ParquetMarketDataWriter::initialize_schema()
{
    std::vector<std::shared_ptr<arrow::Field>> fields;
    fields.reserve(43);

    fields.push_back(arrow::field("TradingDay", arrow::utf8()));
    fields.push_back(arrow::field("InstrumentID", arrow::utf8()));
    fields.push_back(arrow::field("ExchangeID", arrow::utf8()));
    fields.push_back(arrow::field("LastPrice", arrow::float64()));
    fields.push_back(arrow::field("PreSettlementPrice", arrow::float64()));
    fields.push_back(arrow::field("PreClosePrice", arrow::float64()));
    fields.push_back(arrow::field("PreOpenInterest", arrow::float64()));
    fields.push_back(arrow::field("OpenPrice", arrow::float64()));
    fields.push_back(arrow::field("HighestPrice", arrow::float64()));
    fields.push_back(arrow::field("LowestPrice", arrow::float64()));
    fields.push_back(arrow::field("Volume", arrow::int32()));
    fields.push_back(arrow::field("Turnover", arrow::float64()));
    fields.push_back(arrow::field("OpenInterest", arrow::float64()));
    fields.push_back(arrow::field("ClosePrice", arrow::float64()));
    fields.push_back(arrow::field("SettlementPrice", arrow::float64()));
    fields.push_back(arrow::field("UpperLimitPrice", arrow::float64()));
    fields.push_back(arrow::field("LowerLimitPrice", arrow::float64()));
    fields.push_back(arrow::field("PreDelta", arrow::float64()));
    fields.push_back(arrow::field("CurrDelta", arrow::float64()));
    fields.push_back(arrow::field("UpdateTime", arrow::utf8()));
    fields.push_back(arrow::field("UpdateMillisec", arrow::int32()));

    for (int i = 1; i <= 5; ++i)
    {
        fields.push_back(arrow::field("BidPrice" + std::to_string(i), arrow::float64()));
        fields.push_back(arrow::field("BidVolume" + std::to_string(i), arrow::int32()));
        fields.push_back(arrow::field("AskPrice" + std::to_string(i), arrow::float64()));
        fields.push_back(arrow::field("AskVolume" + std::to_string(i), arrow::int32()));
    }

    fields.push_back(arrow::field("AveragePrice", arrow::float64()));
    fields.push_back(arrow::field("ActionDay", arrow::utf8()));

    impl_->schema = arrow::schema(fields);
}

bool ParquetMarketDataWriter::write(const MarketTick &tick)
{
    if (closed_)
    {
        return false;
    }

    try
    {
        append_to_buffer(tick);
        record_count_++;

        if (impl_->row_buffer.size() >= std::max<size_t>(1, config_.row_group_size))
        {
            flush_buffer();
        }

        return true;
    }
    catch (const std::exception &ex)
    {
        spdlog::error("Failed to write market data: {}", ex.what());
        return false;
    }
}

void ParquetMarketDataWriter::append_to_buffer(const MarketTick &tick)
{
    impl_->row_buffer.push_back(tick);
}

void ParquetMarketDataWriter::flush_buffer()
{
    auto &rows = impl_->row_buffer;
    if (rows.empty())
    {
        return;
    }

    try
    {
        const size_t n = rows.size();
        const auto row_count = static_cast<int64_t>(n);

        // Build lightweight sort keys in a single pass while summing exact variable string lengths.
        // Sorting 24-byte keys with index tie-breaking achieves stable InstrumentID ordering with
        // zero 72-MB merge buffer allocations and zero 384-byte MarketTick moves.
        auto &keys = impl_->sort_keys;
        keys.resize(n);
        int64_t total_trading_day_bytes = 0;
        int64_t total_instrument_bytes = 0;
        int64_t total_exchange_bytes = 0;
        int64_t total_update_time_bytes = 0;
        int64_t total_action_day_bytes = 0;

        for (size_t i = 0; i < n; ++i)
        {
            const auto &r = rows[i];
            const std::string_view inst_sv = bounded_sv(r.instrument_id);
            keys[i] = RowSortKey{inst_sv, static_cast<uint32_t>(i)};
            total_trading_day_bytes += static_cast<int64_t>(bounded_sv(r.trading_day).size());
            total_instrument_bytes += static_cast<int64_t>(inst_sv.size());
            total_exchange_bytes += static_cast<int64_t>(bounded_sv(r.exchange_id).size());
            total_update_time_bytes += static_cast<int64_t>(bounded_sv(r.update_time).size());
            total_action_day_bytes += static_cast<int64_t>(bounded_sv(r.action_day).size());
        }

        std::sort(keys.begin(), keys.end(), [](const RowSortKey &a, const RowSortKey &b) noexcept {
            return a.instrument_id != b.instrument_id ? (a.instrument_id < b.instrument_id) : (a.index < b.index);
        });

#define RESERVE_BUILDER(builder) check_arrow_status((builder).Reserve(row_count))
#define RESERVE_STRING_BUILDER(builder, bytes)                                                                         \
    do                                                                                                                 \
    {                                                                                                                  \
        check_arrow_status((builder).Reserve(row_count));                                                              \
        check_arrow_status((builder).ReserveData(bytes));                                                              \
    } while (0)

        RESERVE_STRING_BUILDER(impl_->trading_day_builder, total_trading_day_bytes);
        RESERVE_STRING_BUILDER(impl_->instrument_id_builder, total_instrument_bytes);
        RESERVE_STRING_BUILDER(impl_->exchange_id_builder, total_exchange_bytes);
        RESERVE_BUILDER(impl_->last_price_builder);
        RESERVE_BUILDER(impl_->pre_settlement_price_builder);
        RESERVE_BUILDER(impl_->pre_close_price_builder);
        RESERVE_BUILDER(impl_->pre_open_interest_builder);
        RESERVE_BUILDER(impl_->open_price_builder);
        RESERVE_BUILDER(impl_->highest_price_builder);
        RESERVE_BUILDER(impl_->lowest_price_builder);
        RESERVE_BUILDER(impl_->volume_builder);
        RESERVE_BUILDER(impl_->turnover_builder);
        RESERVE_BUILDER(impl_->open_interest_builder);
        RESERVE_BUILDER(impl_->close_price_builder);
        RESERVE_BUILDER(impl_->settlement_price_builder);
        RESERVE_BUILDER(impl_->upper_limit_price_builder);
        RESERVE_BUILDER(impl_->lower_limit_price_builder);
        RESERVE_BUILDER(impl_->pre_delta_builder);
        RESERVE_BUILDER(impl_->curr_delta_builder);
        RESERVE_STRING_BUILDER(impl_->update_time_builder, total_update_time_bytes);
        RESERVE_BUILDER(impl_->update_millisec_builder);

        for (int i = 0; i < 5; ++i)
        {
            RESERVE_BUILDER(impl_->bid_price_builders[i]);
            RESERVE_BUILDER(impl_->bid_volume_builders[i]);
            RESERVE_BUILDER(impl_->ask_price_builders[i]);
            RESERVE_BUILDER(impl_->ask_volume_builders[i]);
        }

        RESERVE_BUILDER(impl_->average_price_builder);
        RESERVE_STRING_BUILDER(impl_->action_day_builder, total_action_day_bytes);

#undef RESERVE_STRING_BUILDER
#undef RESERVE_BUILDER

        for (const auto &key : keys)
        {
            const auto &row = rows[key.index];
            append_bounded_string(impl_->trading_day_builder, bounded_sv(row.trading_day));
            append_bounded_string(impl_->instrument_id_builder, key.instrument_id);
            append_bounded_string(impl_->exchange_id_builder, bounded_sv(row.exchange_id));
            append_ctp_double_unsafe(impl_->last_price_builder, row.last_price);
            append_ctp_double_unsafe(impl_->pre_settlement_price_builder, row.pre_settlement_price);
            append_ctp_double_unsafe(impl_->pre_close_price_builder, row.pre_close_price);
            append_ctp_double_unsafe(impl_->pre_open_interest_builder, row.pre_open_interest);
            append_ctp_double_unsafe(impl_->open_price_builder, row.open_price);
            append_ctp_double_unsafe(impl_->highest_price_builder, row.highest_price);
            append_ctp_double_unsafe(impl_->lowest_price_builder, row.lowest_price);
            impl_->volume_builder.UnsafeAppend(row.volume);
            append_ctp_double_unsafe(impl_->turnover_builder, row.turnover);
            append_ctp_double_unsafe(impl_->open_interest_builder, row.open_interest);
            append_ctp_double_unsafe(impl_->close_price_builder, row.close_price);
            append_ctp_double_unsafe(impl_->settlement_price_builder, row.settlement_price);
            append_ctp_double_unsafe(impl_->upper_limit_price_builder, row.upper_limit_price);
            append_ctp_double_unsafe(impl_->lower_limit_price_builder, row.lower_limit_price);
            append_ctp_double_unsafe(impl_->pre_delta_builder, row.pre_delta);
            append_ctp_double_unsafe(impl_->curr_delta_builder, row.curr_delta);
            append_bounded_string(impl_->update_time_builder, bounded_sv(row.update_time));
            impl_->update_millisec_builder.UnsafeAppend(row.update_millisec);

            for (size_t i = 0; i < 5; ++i)
            {
                append_ctp_double_unsafe(impl_->bid_price_builders[i], row.bid_price[i]);
                impl_->bid_volume_builders[i].UnsafeAppend(row.bid_volume[i]);
                append_ctp_double_unsafe(impl_->ask_price_builders[i], row.ask_price[i]);
                impl_->ask_volume_builders[i].UnsafeAppend(row.ask_volume[i]);
            }

            append_ctp_double_unsafe(impl_->average_price_builder, row.average_price);
            append_bounded_string(impl_->action_day_builder, bounded_sv(row.action_day));
        }

        std::vector<std::shared_ptr<arrow::Array>> arrays;
        arrays.reserve(impl_->schema->num_fields());

#define FINISH_BUILDER(builder)                                                                                        \
    do                                                                                                                 \
    {                                                                                                                  \
        auto result = (builder).Finish();                                                                              \
        if (!result.ok())                                                                                              \
        {                                                                                                              \
            throw std::runtime_error(result.status().ToString());                                                      \
        }                                                                                                              \
        if ((*result)->length() != row_count)                                                                          \
        {                                                                                                              \
            throw std::runtime_error("Unexpected Arrow array length after finishing builder");                         \
        }                                                                                                              \
        arrays.push_back(*result);                                                                                     \
    } while (0)

        FINISH_BUILDER(impl_->trading_day_builder);
        FINISH_BUILDER(impl_->instrument_id_builder);
        FINISH_BUILDER(impl_->exchange_id_builder);
        FINISH_BUILDER(impl_->last_price_builder);
        FINISH_BUILDER(impl_->pre_settlement_price_builder);
        FINISH_BUILDER(impl_->pre_close_price_builder);
        FINISH_BUILDER(impl_->pre_open_interest_builder);
        FINISH_BUILDER(impl_->open_price_builder);
        FINISH_BUILDER(impl_->highest_price_builder);
        FINISH_BUILDER(impl_->lowest_price_builder);
        FINISH_BUILDER(impl_->volume_builder);
        FINISH_BUILDER(impl_->turnover_builder);
        FINISH_BUILDER(impl_->open_interest_builder);
        FINISH_BUILDER(impl_->close_price_builder);
        FINISH_BUILDER(impl_->settlement_price_builder);
        FINISH_BUILDER(impl_->upper_limit_price_builder);
        FINISH_BUILDER(impl_->lower_limit_price_builder);
        FINISH_BUILDER(impl_->pre_delta_builder);
        FINISH_BUILDER(impl_->curr_delta_builder);
        FINISH_BUILDER(impl_->update_time_builder);
        FINISH_BUILDER(impl_->update_millisec_builder);

        for (int i = 0; i < 5; ++i)
        {
            FINISH_BUILDER(impl_->bid_price_builders[i]);
            FINISH_BUILDER(impl_->bid_volume_builders[i]);
            FINISH_BUILDER(impl_->ask_price_builders[i]);
            FINISH_BUILDER(impl_->ask_volume_builders[i]);
        }

        FINISH_BUILDER(impl_->average_price_builder);
        FINISH_BUILDER(impl_->action_day_builder);

#undef FINISH_BUILDER

        auto table = arrow::Table::Make(impl_->schema, arrays);

        auto status = impl_->writer->WriteTable(*table, table->num_rows());
        if (!status.ok())
        {
            throw std::runtime_error("Failed to write table: " + status.ToString());
        }

        spdlog::debug("Wrote row group with {} records", table->num_rows());

        keys.clear();
        rows.clear();
    }
    catch (const std::exception &ex)
    {
        impl_->reset_all_builders();
        spdlog::error("Failed to flush Parquet row group buffer: {}", ex.what());
        throw;
    }
}

bool ParquetMarketDataWriter::flush()
{
    try
    {
        flush_buffer();
        return true;
    }
    catch (const std::exception &ex)
    {
        spdlog::error("Failed to flush Parquet writer: {}", ex.what());
        return false;
    }
}

size_t ParquetMarketDataWriter::file_size() const
{
    try
    {
        if (impl_->outfile)
        {
            auto result = impl_->outfile->Tell();
            if (result.ok())
            {
                return static_cast<size_t>(*result);
            }
        }
    }
    catch (...)
    {
    }
    return 0;
}

// ============================================================================
// ParquetBatchWriter implementation
// ============================================================================

ParquetBatchWriter::ParquetBatchWriter(const std::filesystem::path &base_path, const std::string &trading_day,
                                       const ParquetMarketDataWriter::Config &config)
    : base_path_(base_path), trading_day_(trading_day), config_(config)
{
    if (!is_valid_trading_day(trading_day_))
    {
        throw FileException(std::format("Invalid trading day '{}': expected 8 digits (YYYYMMDD)", trading_day_));
    }

    try
    {
        if (!base_path_.empty())
        {
            std::error_code ec;
            const bool created = std::filesystem::create_directories(base_path_, ec);
            if (ec)
            {
                spdlog::error("Failed to create directory {}: {}", path_to_utf8_string(base_path_), ec.message());
                throw std::runtime_error("Failed to create directory: " + ec.message());
            }
            if (created)
            {
                spdlog::info("Created trading day directory: {}", path_to_utf8_string(base_path_));
            }
        }

        // Generate timestamped filename for this session in fixed China Standard Time (UTC+8)
        const auto now = std::chrono::system_clock::now();
        const auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(now.time_since_epoch()) % 1000;
        const std::tm tm = time_utils::to_china_tm(now);

        std::string filename =
            std::format("{:04d}{:02d}{:02d}_{:02d}{:02d}{:02d}_{:03d}.parquet", tm.tm_year + 1900, tm.tm_mon + 1,
                        tm.tm_mday, tm.tm_hour, tm.tm_min, tm.tm_sec, static_cast<int>(ms.count()));

        current_file_path_ = base_path_ / filename;

        writer_ = std::make_unique<ParquetMarketDataWriter>(current_file_path_, config_);
        spdlog::info("Created Parquet writer in trading day folder: {}", path_to_utf8_string(current_file_path_));
        spdlog::info("Trading day: {}, all files will be stored in: {}", trading_day_, path_to_utf8_string(base_path_));
    }
    catch (const std::exception &ex)
    {
        spdlog::error("Failed to create Parquet writer: {}", ex.what());
        throw;
    }
}

ParquetBatchWriter::~ParquetBatchWriter()
{
    if (!close_all())
    {
        spdlog::critical("Parquet batch writer did not close cleanly");
    }
    spdlog::info("ParquetBatchWriter closed. Data saved to: {}", path_to_utf8_string(current_file_path_));
}

bool ParquetBatchWriter::write(const MarketTick &tick)
{
    if (!writer_)
    {
        return false;
    }
    return writer_->write(tick);
}

bool ParquetBatchWriter::flush()
{
    if (!writer_)
    {
        return true;
    }
    return writer_->flush();
}

bool ParquetBatchWriter::close_all()
{
    if (!writer_)
    {
        return true;
    }
    const bool success = writer_->close();
    writer_.reset();
    return success;
}

size_t ParquetBatchWriter::total_record_count() const noexcept
{
    return writer_ ? writer_->record_count() : 0;
}

size_t ParquetBatchWriter::writer_count() const noexcept
{
    return writer_ ? 1 : 0;
}

} // namespace cfmdc
