#include <algorithm>
#include <catch2/catch_test_macros.hpp>
#include <cfloat>
#include <cmath>
#include <cstring>
#include <filesystem>
#include <limits>
#include <string>
#include <string_view>
#include <type_traits>
#include <vector>

#include "cfmdc/types/FrontServer.h"
#include "cfmdc/types/MarketTick.h"
#include "cfmdc/utils/Error.h"
#include "cfmdc/utils/Helpers.h"

using namespace cfmdc;

TEST_CASE("CtpError and exception hierarchy", "[error]")
{
    CtpError ok(0, "");
    REQUIRE_FALSE(ok.is_error());
    REQUIRE_NOTHROW(ok.throw_if_error());

    CtpError err(100, "Connection failed");
    REQUIRE(err.is_error());
    REQUIRE(err.error_id() == 100);
    REQUIRE(err.error_msg() == "Connection failed");
    REQUIRE_THROWS_AS(err.throw_if_error(), CtpException);
    REQUIRE_THROWS_AS(err.throw_if_error<ConnectionException>(), ConnectionException);

    AuthenticationException auth_ex(102, "Auth error");
    REQUIRE(auth_ex.error_code() == 102);

    LoginException login_ex(103, "Login error");
    REQUIRE(login_ex.error_code() == 103);
}

TEST_CASE("check_response converts GBK error messages to UTF-8 and strips control characters", "[error][encoding]")
{
    CThostFtdcRspInfoField rsp{};
    rsp.ErrorID = 3;
    // "CTP:不合法的登录" encoded in GBK followed by ANSI escape
    constexpr char kGbkMsg[] = "CTP:\xb2\xbb\xba\xcf\xb7\xa8\xb5\xc4\xb5\xc7\xc2\xbc\x1b[31m";
    safe_strcpy(rsp.ErrorMsg, kGbkMsg);

    const auto err = check_response(&rsp);
    REQUIRE(err.is_error());
    REQUIRE(err.error_id() == 3);
    REQUIRE(is_valid_utf8(err.error_msg()));
    REQUIRE(err.error_msg() == "CTP:不合法的登录?[31m");
}

TEST_CASE("bounded_sv and safe_copy_bounded prevent over-reads on unterminated buffers", "[helpers][safety]")
{
    constexpr char kEmpty[8]{};
    static_assert(bounded_sv(kEmpty).empty());

    constexpr char kUnterminated[8] = {'2', '0', '2', '5', '0', '1', '0', '2'};
    static_assert(bounded_sv(kUnterminated) == "20250102");

    struct GuardedBuffer
    {
        char buf[8];
        char guard[8];
    } guarded{{'2', '0', '2', '5', '0', '1', '0', '2'}, {'X', 'X', 'X', 'X', 'X', 'X', 'X', '\0'}};

    const std::string_view sv = bounded_sv(guarded.buf);
    REQUIRE(sv.size() == 8);
    REQUIRE(sv == "20250102");

    char exact_dest[9]{};
    safe_copy_bounded(exact_dest, guarded.buf);
    REQUIRE(std::string_view(exact_dest) == "20250102");
    REQUIRE(exact_dest[8] == '\0');
}

TEST_CASE("is_valid_trading_day, is_safe_instrument_id, and is_safe_exchange_id validation", "[helpers][validation]")
{
    REQUIRE(is_valid_trading_day("20250102"));
    REQUIRE_FALSE(is_valid_trading_day(""));
    REQUIRE_FALSE(is_valid_trading_day("2025-01-02"));
    REQUIRE_FALSE(is_valid_trading_day("../20250"));

    SECTION("Instrument ID validation")
    {
        REQUIRE(is_safe_instrument_id("rb2505"));
        REQUIRE(is_safe_instrument_id("IO2505-P-3800"));
        REQUIRE(is_safe_instrument_id("SP rb2505&rb2509"));
        REQUIRE(is_safe_instrument_id("A" + std::string(62, '1')));

        REQUIRE_FALSE(is_safe_instrument_id(""));
        REQUIRE_FALSE(is_safe_instrument_id(std::string(64, 'a')));
        REQUIRE_FALSE(is_safe_instrument_id("=CMD"));
        REQUIRE_FALSE(is_safe_instrument_id("../rb2505"));
        REQUIRE_FALSE(is_safe_instrument_id("rb,2505"));
        REQUIRE_FALSE(is_safe_instrument_id("rb\n2505"));
    }

    SECTION("Exchange ID validation")
    {
        REQUIRE(is_safe_exchange_id(""));
        REQUIRE(is_safe_exchange_id("SHFE"));
        REQUIRE(is_safe_exchange_id("CFFEX"));
        REQUIRE(is_safe_exchange_id("GFEX_01"));

        REQUIRE_FALSE(is_safe_exchange_id("123456789")); // > 8 chars
        REQUIRE_FALSE(is_safe_exchange_id("SH,FE"));
        REQUIRE_FALSE(is_safe_exchange_id("SHFE\n"));
        REQUIRE_FALSE(is_safe_exchange_id("=SHFE"));
        REQUIRE_FALSE(is_safe_exchange_id("SH/FE"));
    }

    SECTION("Log sanitization")
    {
        REQUIRE(sanitize_for_log("rb2505\r\n\x1b[2J") == "rb2505???[2J");
    }
}

TEST_CASE("is_valid_ctp_price filters sentinels while preserving zero and negative spreads", "[helpers][price]")
{
    REQUIRE(is_valid_ctp_price(0.0));
    REQUIRE(is_valid_ctp_price(-0.0));
    REQUIRE(is_valid_ctp_price(3500.5));
    REQUIRE(is_valid_ctp_price(-12.5));

    REQUIRE_FALSE(is_valid_ctp_price(DBL_MAX));
    REQUIRE_FALSE(is_valid_ctp_price(-DBL_MAX));
    REQUIRE_FALSE(is_valid_ctp_price(INVALID_PRICE));
    REQUIRE_FALSE(is_valid_ctp_price(-INVALID_PRICE));
    REQUIRE_FALSE(is_valid_ctp_price(INVALID_PRICE * 0.5));
    REQUIRE_FALSE(is_valid_ctp_price(-(INVALID_PRICE * 0.5)));
    REQUIRE_FALSE(is_valid_ctp_price(std::numeric_limits<double>::quiet_NaN()));
    REQUIRE_FALSE(is_valid_ctp_price(std::numeric_limits<double>::infinity()));
    REQUIRE_FALSE(is_valid_ctp_price(-std::numeric_limits<double>::infinity()));
}

TEST_CASE("MarketTick::from_ctp preserves full 80-char CTP InstrumentID without truncation", "[market_tick]")
{
    static_assert(std::is_trivially_copyable_v<MarketTick>);
    static_assert(sizeof(MarketTick::instrument_id) == sizeof(TThostFtdcInstrumentIDType));

    CThostFtdcDepthMarketDataField raw{};
    std::memcpy(raw.TradingDay, "20250102", 8);
    std::memcpy(raw.ActionDay, "20250101", 8);
    std::memcpy(raw.UpdateTime, "21:05:30", 8);
    std::memcpy(raw.ExchangeID, "SHFE", 4);
    std::memset(raw.InstrumentID, 'X', sizeof(raw.InstrumentID)); // Unterminated 81-byte buffer

    raw.LastPrice = -12.5;
    raw.ClosePrice = DBL_MAX;
    raw.Volume = 42;
    raw.UpdateMillisec = 500;
    raw.BidPrice1 = 100.1;
    raw.BidVolume1 = 11;
    raw.AskPrice1 = 100.2;
    raw.AskVolume1 = 21;

    const MarketTick tick = MarketTick::from_ctp(raw);

    REQUIRE(std::string_view(tick.trading_day) == "20250102");
    REQUIRE(std::string_view(tick.action_day) == "20250101");
    REQUIRE(std::string_view(tick.update_time) == "21:05:30");
    REQUIRE(std::string_view(tick.exchange_id) == "SHFE");
    // Preserves full 80 characters so downstream is_safe_instrument_id (> 63) rejects it cleanly
    REQUIRE(std::string_view(tick.instrument_id).size() == 80);
    REQUIRE_FALSE(is_safe_instrument_id(bounded_sv(tick.instrument_id)));

    REQUIRE(tick.last_price == -12.5);
    REQUIRE(tick.close_price == DBL_MAX);
    REQUIRE(tick.volume == 42);
    REQUIRE(tick.update_millisec == 500);
}

TEST_CASE("FrontServer::clear_auth_code and clear_secrets scrub credentials", "[front_server][security]")
{
    FrontServer server = FrontServer::Builder()
                             .md_url("tcp://127.0.0.1:41213")
                             .td_url("tcp://127.0.0.1:41205")
                             .broker_id("9999")
                             .user_id("123456")
                             .password(std::string(64, 'P'))
                             .user_product_info("cfmdc")
                             .auth_code(std::string(64, 'A'))
                             .app_id("simnow_client_test")
                             .build();

    REQUIRE(server.validate());

    server.clear_auth_code();
    REQUIRE(server.auth_code().empty());
    REQUIRE_FALSE(server.password().empty());

    server.clear_secrets();
    REQUIRE(server.password().empty());
    REQUIRE(server.auth_code().empty());
    REQUIRE_FALSE(server.validate());
}

TEST_CASE("path_to_utf8_string preserves Unicode path characters across platforms", "[helpers][utf8]")
{
    const auto u8_dir = std::filesystem::path(u8"行情数据/20250102/测试.parquet");
    const std::string utf8 = path_to_utf8_string(u8_dir);
    REQUIRE(is_valid_utf8(utf8));
    REQUIRE(utf8.contains("行情数据"));
    REQUIRE(utf8.contains("测试.parquet"));
}

TEST_CASE("available_cpu_cores, resolve_worker_core, and set_current_thread_name", "[helpers][cpu_affinity]")
{
    set_current_thread_name("cfmdc-test");
    set_current_thread_name("cfmdc-very-long-thread-name-truncated");

    const auto cores = available_cpu_cores();
    REQUIRE_FALSE(cores.empty());
    REQUIRE(std::is_sorted(cores.begin(), cores.end()));
    REQUIRE(cores.front() >= 0);

    REQUIRE(resolve_worker_core(-1) == -1);
    REQUIRE(resolve_worker_core(999999) == -1);

    REQUIRE(resolve_worker_core_for_available(-2, {}) == -1);
    REQUIRE(resolve_worker_core_for_available(0, {}) == -1);
    REQUIRE(resolve_worker_core_for_available(-2, {0}) == -1);
    REQUIRE(resolve_worker_core_for_available(-2, {0, 1}) == 1);
    REQUIRE(resolve_worker_core_for_available(-2, {0, 2, 5}) == 5);
    REQUIRE(resolve_worker_core_for_available(2, {0, 2, 5}) == 2);
    REQUIRE(resolve_worker_core_for_available(1, {0, 2, 5}) == -1);
}
