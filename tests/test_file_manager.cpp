#include <arrow/api.h>
#include <arrow/io/file.h>
#include <parquet/arrow/reader.h>
#include <parquet/file_reader.h>
#include <parquet/metadata.h>

#include <algorithm>
#include <atomic>
#include <catch2/catch_test_macros.hpp>
#include <chrono>
#include <cmath>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <limits>
#include <memory>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

#include "cfmdc/utils/Error.h"
#include "cfmdc/utils/FileManager.h"
#include "cfmdc/utils/Helpers.h"

using namespace cfmdc;
using namespace std::chrono_literals;

namespace
{

class TempDir
{
  public:
    explicit TempDir(std::string_view prefix = "cfmdc_test")
    {
        static std::atomic<uint64_t> seq{0};
        const auto tick = std::chrono::steady_clock::now().time_since_epoch().count();
        const auto id = seq.fetch_add(1, std::memory_order_relaxed);
        path_ = std::filesystem::temp_directory_path() /
                (std::string(prefix) + "_" + std::to_string(tick) + "_" + std::to_string(id));
        std::filesystem::create_directories(path_);
    }

    ~TempDir()
    {
        std::error_code ec;
        std::filesystem::remove_all(path_, ec);
    }

    TempDir(const TempDir &) = delete;
    TempDir &operator=(const TempDir &) = delete;

    const std::filesystem::path &path() const noexcept
    {
        return path_;
    }

  private:
    std::filesystem::path path_;
};

MarketTick make_tick(std::string_view instrument_id = "rb2505", std::string_view update_time = "09:30:00")
{
    MarketTick tick{};
    safe_strcpy(tick.trading_day, "20250102");
    safe_strcpy(tick.action_day, "20250102");
    safe_strcpy(tick.exchange_id, "SHFE");
    safe_strcpy(tick.instrument_id, instrument_id);
    safe_strcpy(tick.update_time, update_time);
    tick.last_price = 3500.0;
    return tick;
}

CThostFtdcDepthMarketDataField make_raw_ctp_tick(std::string_view instrument_id = "rb2505",
                                                 std::string_view update_time = "09:30:00")
{
    CThostFtdcDepthMarketDataField raw{};
    safe_strcpy(raw.TradingDay, "20250102");
    safe_strcpy(raw.ActionDay, "20250102");
    safe_strcpy(raw.ExchangeID, "SHFE");
    safe_strcpy(raw.InstrumentID, instrument_id);
    safe_strcpy(raw.UpdateTime, update_time);
    raw.LastPrice = 3500.0;
    return raw;
}

std::filesystem::path find_single_parquet_file(const std::filesystem::path &dir)
{
    for (const auto &entry : std::filesystem::directory_iterator(dir))
    {
        if (entry.path().extension() == ".parquet")
        {
            return entry.path();
        }
    }
    return {};
}

} // namespace

TEST_CASE("AsyncFileManager validates date arguments and fails fast when target directory is a file",
          "[file_manager][failure]")
{
    TempDir tmp("cfmdc_failure");

    REQUIRE_THROWS_AS(AsyncFileManager(tmp.path() / "p", "bad_date", "20250101", "20250102", "09:00:00"),
                      FileException);
    REQUIRE_THROWS_AS(AsyncFileManager(tmp.path() / "p", "20250102", "bad_base", "20250102", "09:00:00"),
                      FileException);
    REQUIRE_THROWS_AS(AsyncFileManager(tmp.path() / "p", "20250102", "20250101", "bad_next", "09:00:00"),
                      FileException);

    const auto invalid_directory = tmp.path() / "storage_path_is_a_file.tmp";
    {
        std::ofstream marker(invalid_directory);
        REQUIRE(marker.is_open());
    }

    REQUIRE_THROWS(AsyncFileManager(invalid_directory, "20250102", "20250101", "20250102", "09:00:00"));
}

TEST_CASE("AsyncFileManager rejects unsafe or over-length InstrumentIDs and unsafe ExchangeIDs",
          "[file_manager][security]")
{
    TempDir tmp("cfmdc_security");
    const auto parquet_dir = tmp.path() / "parquet";

    auto manager = std::make_unique<AsyncFileManager>(parquet_dir, "20250102", "20250101", "20250102", "09:00:00");

    // Malicious / unsafe InstrumentIDs
    REQUIRE(manager->write_market_data_async(make_tick("../../evil", "09:30:00")));
    REQUIRE(manager->write_market_data_async(make_tick("=HYPERLINK(\"http://x\")", "09:30:00")));

    // 70-char raw CTP InstrumentID must NOT be truncated to 63 chars and stored; it must be rejected!
    CThostFtdcDepthMarketDataField overlong_raw = make_raw_ctp_tick("rb2505", "09:30:00");
    const std::string id_70(70, 'A');
    std::memcpy(overlong_raw.InstrumentID, id_70.data(), id_70.size());
    overlong_raw.InstrumentID[id_70.size()] = '\0';
    REQUIRE(manager->write_market_data_async(overlong_raw));

    // Unsafe ExchangeID
    MarketTick bad_exchange = make_tick("rb2505", "09:30:00");
    safe_strcpy(bad_exchange.exchange_id, "SH,FE\n");
    REQUIRE(manager->write_market_data_async(bad_exchange));

    // Valid MarketTick + valid raw CTP tick (zero-copy try_emplace path)
    REQUIRE(manager->write_market_data_async(make_tick("rb2505", "09:30:00")));
    REQUIRE(manager->write_market_data_async(make_raw_ctp_tick("rb2505", "09:30:01")));

    manager->stop();
    REQUIRE(manager->flush_all());
    REQUIRE(manager->close_all());

    const auto stats = manager->get_statistics();
    REQUIRE_FALSE(manager->has_fatal_error());
    REQUIRE(stats.write_failures == 0);
    REQUIRE(stats.invalid_records == 4);
    REQUIRE(stats.filtered_records == 0);
    REQUIRE(stats.total_records == 2);
}

TEST_CASE("AsyncFileManager respects FilterUpdateTime option while always rejecting malformed HH:MM:SS",
          "[file_manager][filter]")
{
    TempDir tmp("cfmdc_filter");

    SECTION("Default FilterUpdateTime = true filters outside-window ticks")
    {
        auto manager =
            std::make_unique<AsyncFileManager>(tmp.path() / "filtered", "20250102", "20250101", "20250102", "09:00:00");

        REQUIRE(manager->write_market_data_async(make_tick("rb2505", "16:00:00"))); // outside Day window
        REQUIRE(manager->write_market_data_async(make_tick("rb2505", "99:99:99"))); // invalid HH:MM:SS
        REQUIRE(manager->write_market_data_async(make_tick("rb2505", "09:30:00"))); // inside Day window

        manager->stop();
        REQUIRE(manager->flush_all());
        REQUIRE(manager->close_all());

        const auto stats = manager->get_statistics();
        REQUIRE(stats.filtered_records == 2);
        REQUIRE(stats.total_records == 1);
    }

    SECTION("FilterUpdateTime = false keeps valid outside-window ticks while rejecting malformed timestamps")
    {
        AsyncFileManager::Options opts;
        opts.filter_update_time = false;
        auto manager = std::make_unique<AsyncFileManager>(tmp.path() / "unfiltered", "20250102", "20250101", "20250102",
                                                          "09:00:00", opts);

        REQUIRE(manager->write_market_data_async(make_tick("rb2505", "16:00:00"))); // stored when filter disabled
        REQUIRE(manager->write_market_data_async(make_tick("rb2505", "02:00:00"))); // stored when filter disabled
        REQUIRE(manager->write_market_data_async(make_tick("rb2505", "99:99:99"))); // malformed -> still rejected

        manager->stop();
        REQUIRE(manager->flush_all());
        REQUIRE(manager->close_all());

        const auto stats = manager->get_statistics();
        REQUIRE(stats.filtered_records == 1);
        REQUIRE(stats.total_records == 2);
    }
}

TEST_CASE("ParquetBatchWriter supports Unicode directories and writes nullable 43-column Arrow table",
          "[file_manager][parquet]")
{
    TempDir tmp("cfmdc_parquet_readback");
    const auto parquet_dir = tmp.path() / std::filesystem::path(u8"行情_parquet");

    REQUIRE_THROWS_AS(ParquetBatchWriter(parquet_dir, "202501"), FileException);

    {
        AsyncFileManager::Options options;
        options.worker_core = -2;
        options.parquet_row_group_size = 64;

        auto manager =
            std::make_unique<AsyncFileManager>(parquet_dir, "20250102", "20250101", "20250102", "21:00:00", options);

        auto tick0 = make_tick("rb2505", "21:30:00");
        tick0.last_price = INVALID_PRICE;
        tick0.open_price = -0.0; // Must normalize -0.0 to +0.0
        tick0.pre_open_interest = std::numeric_limits<double>::infinity();
        tick0.turnover = 123456.78;
        tick0.open_interest = 0.0;
        tick0.bid_price[0] = std::numeric_limits<double>::quiet_NaN();
        tick0.ask_price[0] = 0.0;
        tick0.average_price = INVALID_PRICE;

        auto tick1 = make_tick("ag2506", "01:15:00");
        tick1.last_price = 0.0;
        tick1.open_price = 5200.5;
        tick1.turnover = 987654.321;
        tick1.bid_price[0] = -12.5;
        tick1.ask_price[0] = -INVALID_PRICE;
        tick1.average_price = 0.0;

        REQUIRE(manager->write_market_data_async(tick0));
        REQUIRE(manager->write_market_data_async(tick1));

        manager->stop();
        REQUIRE(manager->flush_all());
        REQUIRE(manager->close_all());

        const auto stats = manager->get_statistics();
        REQUIRE_FALSE(manager->has_fatal_error());
        REQUIRE(stats.total_records == 2);
    }

    const auto parquet_file = find_single_parquet_file(parquet_dir);
    REQUIRE_FALSE(parquet_file.empty());

    auto infile_result = arrow::io::ReadableFile::Open(path_to_utf8_string(parquet_file));
    REQUIRE(infile_result.ok());

    auto reader_result = parquet::arrow::OpenFile(*infile_result, arrow::default_memory_pool());
    REQUIRE(reader_result.ok());

    auto table_result = (*reader_result)->ReadTable();
    REQUIRE(table_result.ok());
    std::shared_ptr<arrow::Table> table = *table_result;
    REQUIRE(table != nullptr);

    REQUIRE(table->num_columns() == 43);
    REQUIRE(table->schema()->field(42)->name() == "ActionDay");
    REQUIRE(table->num_rows() == 2);

    auto trading_day = std::static_pointer_cast<arrow::StringArray>(table->GetColumnByName("TradingDay")->chunk(0));
    auto instrument_id = std::static_pointer_cast<arrow::StringArray>(table->GetColumnByName("InstrumentID")->chunk(0));
    auto action_day = std::static_pointer_cast<arrow::StringArray>(table->GetColumnByName("ActionDay")->chunk(0));
    auto last_price = std::static_pointer_cast<arrow::DoubleArray>(table->GetColumnByName("LastPrice")->chunk(0));
    auto open_price = std::static_pointer_cast<arrow::DoubleArray>(table->GetColumnByName("OpenPrice")->chunk(0));
    auto pre_oi = std::static_pointer_cast<arrow::DoubleArray>(table->GetColumnByName("PreOpenInterest")->chunk(0));
    auto turnover = std::static_pointer_cast<arrow::DoubleArray>(table->GetColumnByName("Turnover")->chunk(0));
    auto bid_price1 = std::static_pointer_cast<arrow::DoubleArray>(table->GetColumnByName("BidPrice1")->chunk(0));
    auto ask_price1 = std::static_pointer_cast<arrow::DoubleArray>(table->GetColumnByName("AskPrice1")->chunk(0));
    auto avg_price = std::static_pointer_cast<arrow::DoubleArray>(table->GetColumnByName("AveragePrice")->chunk(0));

    REQUIRE(trading_day->GetString(0) == "20250102");
    REQUIRE(trading_day->GetString(1) == "20250102");
    // Sorted by InstrumentID within the row group: "ag2506" precedes "rb2505".
    REQUIRE(instrument_id->GetString(0) == "ag2506");
    REQUIRE(instrument_id->GetString(1) == "rb2505");
    REQUIRE(action_day->GetString(0) == "20250102"); // 01:15:00 <= 07:00:00 -> next_action_day
    REQUIRE(action_day->GetString(1) == "20250101"); // 21:30:00 -> base_action_day

    REQUIRE_FALSE(last_price->IsNull(0));
    REQUIRE(last_price->Value(0) == 0.0);
    REQUIRE(last_price->IsNull(1));

    REQUIRE_FALSE(open_price->IsNull(1));
    REQUIRE(open_price->Value(1) == 0.0);
    REQUIRE_FALSE(std::signbit(open_price->Value(1))); // -0.0 normalized to +0.0

    REQUIRE(pre_oi->IsNull(1));
    REQUIRE(turnover->Value(0) == 987654.321);
    REQUIRE(turnover->Value(1) == 123456.78);
    REQUIRE(bid_price1->Value(0) == -12.5);
    REQUIRE(bid_price1->IsNull(1));
    REQUIRE(ask_price1->IsNull(0));
    REQUIRE(ask_price1->Value(1) == 0.0);
    REQUIRE(avg_price->Value(0) == 0.0);
    REQUIRE(avg_price->IsNull(1));
}

TEST_CASE("ParquetMarketDataWriter index-permutation sort preserves intra-instrument order and BYTE_STREAM_SPLIT",
          "[file_manager][parquet][sort]")
{
    TempDir tmp("cfmdc_parquet_sort_bss");
    const auto parquet_dir = tmp.path() / "parquet";

    {
        AsyncFileManager::Options options;
        options.parquet_row_group_size = 64;
        auto manager =
            std::make_unique<AsyncFileManager>(parquet_dir, "20250102", "20250101", "20250102", "09:00:00", options);

        auto t1 = make_tick("SP rb2505&rb2509", "09:30:00");
        t1.last_price = -15.0;
        t1.volume = 1;

        auto t2 = make_tick("ag2506", "09:30:00");
        t2.last_price = 7100.0;
        t2.volume = 2;

        auto t3 = make_tick("SP rb2505&rb2509", "09:30:01");
        t3.last_price = -14.0;
        t3.volume = 3;

        auto t4 = make_tick("IF2506", "09:30:01");
        t4.last_price = INVALID_PRICE;
        t4.volume = 4;

        auto t5 = make_tick("ag2506", "09:30:02");
        t5.last_price = 7105.0;
        t5.volume = 5;

        for (const auto &t : {t1, t2, t3, t4, t5})
        {
            REQUIRE(manager->write_market_data_async(t));
        }

        manager->stop();
        REQUIRE(manager->flush_all());
        REQUIRE(manager->close_all());
        REQUIRE_FALSE(manager->has_fatal_error());
    }

    const auto parquet_file = find_single_parquet_file(parquet_dir);
    REQUIRE_FALSE(parquet_file.empty());

    auto infile_result = arrow::io::ReadableFile::Open(path_to_utf8_string(parquet_file));
    REQUIRE(infile_result.ok());
    auto reader_result = parquet::arrow::OpenFile(*infile_result, arrow::default_memory_pool());
    REQUIRE(reader_result.ok());

    auto metadata = (*reader_result)->parquet_reader()->metadata();
    REQUIRE(metadata->num_row_groups() == 1);
    const auto last_price_encodings = metadata->RowGroup(0)->ColumnChunk(3)->encodings();
    REQUIRE(std::find(last_price_encodings.begin(), last_price_encodings.end(), parquet::Encoding::BYTE_STREAM_SPLIT) !=
            last_price_encodings.end());

    auto table_result = (*reader_result)->ReadTable();
    REQUIRE(table_result.ok());
    std::shared_ptr<arrow::Table> table = *table_result;
    REQUIRE(table->num_rows() == 5);

    auto inst = std::static_pointer_cast<arrow::StringArray>(table->GetColumnByName("InstrumentID")->chunk(0));
    auto lp = std::static_pointer_cast<arrow::DoubleArray>(table->GetColumnByName("LastPrice")->chunk(0));
    auto vol = std::static_pointer_cast<arrow::Int32Array>(table->GetColumnByName("Volume")->chunk(0));

    // ASCII order: "IF2506" < "SP rb2505&rb2509" < "ag2506", with intra-instrument arrival order preserved.
    REQUIRE(inst->GetString(0) == "IF2506");
    REQUIRE(lp->IsNull(0));
    REQUIRE(vol->Value(0) == 4);

    REQUIRE(inst->GetString(1) == "SP rb2505&rb2509");
    REQUIRE(lp->Value(1) == -15.0);
    REQUIRE(vol->Value(1) == 1);

    REQUIRE(inst->GetString(2) == "SP rb2505&rb2509");
    REQUIRE(lp->Value(2) == -14.0);
    REQUIRE(vol->Value(2) == 3);

    REQUIRE(inst->GetString(3) == "ag2506");
    REQUIRE(lp->Value(3) == 7100.0);
    REQUIRE(vol->Value(3) == 2);

    REQUIRE(inst->GetString(4) == "ag2506");
    REQUIRE(lp->Value(4) == 7105.0);
    REQUIRE(vol->Value(4) == 5);
}
