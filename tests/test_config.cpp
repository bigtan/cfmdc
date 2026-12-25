#include <atomic>
#include <catch2/catch_test_macros.hpp>
#include <chrono>
#include <cstdlib>
#include <filesystem>
#include <format>
#include <fstream>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#ifdef _WIN32
#include <process.h>
#else
#include <unistd.h>
#endif

#include "cfmdc/config/Config.h"
#include "cfmdc/utils/Error.h"

using namespace cfmdc;

namespace
{

class TempConfigFile
{
  public:
    explicit TempConfigFile(std::string_view content, std::string_view tag = "cfg")
    {
        static std::atomic<uint64_t> counter{0};
        const uint64_t seq = counter.fetch_add(1, std::memory_order_relaxed);
#ifdef _WIN32
        const unsigned long pid = static_cast<unsigned long>(_getpid());
#else
        const unsigned long pid = static_cast<unsigned long>(::getpid());
#endif
        const uint64_t ticks = static_cast<uint64_t>(std::chrono::steady_clock::now().time_since_epoch().count());
        path_ =
            std::filesystem::temp_directory_path() / std::format("cfmdc_test_{}_{}_{}_{}.toml", tag, pid, seq, ticks);

        std::ofstream out(path_, std::ios::binary | std::ios::trunc);
        REQUIRE(out.is_open());
        out << content;
        out.flush();
        REQUIRE(out.good());
    }

    ~TempConfigFile()
    {
        std::error_code ec;
        std::filesystem::remove(path_, ec);
    }

    TempConfigFile(const TempConfigFile &) = delete;
    TempConfigFile &operator=(const TempConfigFile &) = delete;

    std::string path_string() const
    {
        return path_.string();
    }

  private:
    std::filesystem::path path_;
};

class ScopedEnvOverrides
{
  public:
    explicit ScopedEnvOverrides(std::vector<const char *> names)
    {
        saved_.reserve(names.size());
        for (const char *name : names)
        {
            saved_.emplace_back(name, read_env(name));
        }
    }

    ~ScopedEnvOverrides()
    {
        for (const auto &[name, original] : saved_)
        {
            if (original.has_value())
            {
                apply_env(name.c_str(), original->c_str());
            }
            else
            {
                clear_env(name.c_str());
            }
        }
    }

    ScopedEnvOverrides(const ScopedEnvOverrides &) = delete;
    ScopedEnvOverrides &operator=(const ScopedEnvOverrides &) = delete;

    void set(const char *name, const char *value)
    {
        apply_env(name, value);
    }

    void unset(const char *name)
    {
        clear_env(name);
    }

  private:
    static std::optional<std::string> read_env(const char *name)
    {
#ifdef _WIN32
        char *raw = nullptr;
        size_t len = 0;
        if (_dupenv_s(&raw, &len, name) != 0 || raw == nullptr)
        {
            return std::nullopt;
        }
        std::unique_ptr<char, decltype(&std::free)> guard(raw, &std::free);
        return std::string(raw);
#else
        const char *raw = std::getenv(name);
        if (raw == nullptr)
        {
            return std::nullopt;
        }
        return std::string(raw);
#endif
    }

    static void apply_env(const char *name, const char *value)
    {
#ifdef _WIN32
        REQUIRE(_putenv_s(name, value) == 0);
#else
        REQUIRE(setenv(name, value, 1) == 0);
#endif
    }

    static void clear_env(const char *name)
    {
#ifdef _WIN32
        REQUIRE(_putenv_s(name, "") == 0);
#else
        REQUIRE(unsetenv(name) == 0);
#endif
    }

    std::vector<std::pair<std::string, std::optional<std::string>>> saved_;
};

} // namespace

TEST_CASE("Config loads valid Parquet TOML and scrubs secrets", "[config]")
{
    TempConfigFile test_config(R"(
[Front]
MD_Url = "tcp://test.com:10131"
TD_Url = "tcp://test.com:10130"
BrokerID = "9999"
UserID = "test_user"
Password = "test_pass"
UserProductInfo = "test_product"
AuthCode = "test_auth"
AppID = "test_app"

[History]
ParquetPath = "./test_data/parquet"

[Application]
InitTimeout = 30
SubList = "null"
)");

    Config config(test_config.path_string());
    REQUIRE(config.front_servers().size() == 1);
    REQUIRE(config.front_servers()[0].md_url() == "tcp://test.com:10131");
    REQUIRE(config.front_servers()[0].broker_id() == "9999");
    REQUIRE(config.init_timeout() == 30);
    REQUIRE(config.disconnect_timeout() == 60);
    REQUIRE(config.filter_update_time() == true);

    config.clear_secrets();
    REQUIRE(config.front_servers()[0].password().empty());
    REQUIRE(config.front_servers()[0].auth_code().empty());
}

TEST_CASE("Config validates required fields", "[config]")
{
    SECTION("Missing Front section")
    {
        TempConfigFile test_config(R"(
[History]
ParquetPath = "./test_data/parquet"
)");
        REQUIRE_THROWS_AS(Config(test_config.path_string()), ConfigException);
    }

    SECTION("Missing ParquetPath")
    {
        TempConfigFile test_config(R"(
[Front]
MD_Url = "tcp://test.com:10131"
TD_Url = "tcp://test.com:10130"
BrokerID = "9999"
UserID = "test_user"
Password = "test_pass"
UserProductInfo = "test_product"
AuthCode = "test_auth"
AppID = "test_app"

[History]
ParquetRowGroupSize = 100000
)");
        REQUIRE_THROWS_AS(Config(test_config.path_string()), ConfigException);
    }

    SECTION("Empty ParquetPath")
    {
        TempConfigFile test_config(R"(
[Front]
MD_Url = "tcp://test.com:10131"
TD_Url = "tcp://test.com:10130"
BrokerID = "9999"
UserID = "test_user"
Password = "test_pass"
UserProductInfo = "test_product"
AuthCode = "test_auth"
AppID = "test_app"

[History]
ParquetPath = ""
)");
        REQUIRE_THROWS_AS(Config(test_config.path_string()), ConfigException);
    }

    SECTION("Application SubList must be a string")
    {
        TempConfigFile test_config(R"(
[Front]
MD_Url = "tcp://test.com:10131"
TD_Url = "tcp://test.com:10130"
BrokerID = "9999"
UserID = "test_user"
Password = "test_pass"
UserProductInfo = "test_product"
AuthCode = "test_auth"
AppID = "test_app"

[History]
ParquetPath = "./test_data/parquet"

[Application]
SubList = 123
)");
        REQUIRE_THROWS_AS(Config(test_config.path_string()), ConfigException);
    }
}

TEST_CASE("Config rejects removed CSV/Hybrid modes while tolerating deprecated Parquet keys", "[config][migration]")
{
    SECTION("Legacy StorageMode = Parquet and CSVPath/ParquetWorkerThreadCore load with warnings")
    {
        TempConfigFile legacy_parquet(R"(
[Front]
MD_Url = "tcp://test.com:10131"
TD_Url = "tcp://test.com:10130"
BrokerID = "9999"
UserID = "test_user"
Password = "test_pass"
UserProductInfo = "test_product"
AuthCode = "test_auth"
AppID = "test_app"

[History]
StorageMode = "PaRqUeT"
CSVPath = "./old/csv"
ParquetPath = "./data/parquet"

[Application]
WorkerThreadCore = "auto"
ParquetWorkerThreadCore = "auto"
)");
        Config cfg(legacy_parquet.path_string());
        REQUIRE(cfg.parquet_path("20250110").generic_string() == "./data/parquet");
        REQUIRE(cfg.worker_thread_core() == -2);
    }

    SECTION("Removed CSV and Hybrid StorageMode values fail fast")
    {
        for (const std::string_view removed_mode :
             {"\"CSV\"", "\"csv\"", "\"Hybrid\"", "\"hybrid\"", "\"unknown\"", "1"})
        {
            TempConfigFile bad_cfg(std::format(R"(
[Front]
MD_Url = "tcp://test.com:10131"
TD_Url = "tcp://test.com:10130"
BrokerID = "9999"
UserID = "test_user"
Password = "test_pass"
UserProductInfo = "test_product"
AuthCode = "test_auth"
AppID = "test_app"

[History]
StorageMode = {}
ParquetPath = "./data/parquet"
)",
                                               removed_mode));
            REQUIRE_THROWS_AS(Config(bad_cfg.path_string()), ConfigException);
        }
    }
}

TEST_CASE("Config supports multiple servers and rejects mismatched accounts", "[config]")
{
    TempConfigFile test_config(R"(
[[Front]]
MD_Url = "tcp://server1.com:10131"
TD_Url = "tcp://server1.com:10130"
BrokerID = "9999"
UserID = "test_user"
Password = "test_pass"
UserProductInfo = "test_product"
AuthCode = "test_auth"
AppID = "test_app"

[[Front]]
MD_Url = "tcp://server2.com:10131"
TD_Url = "tcp://server2.com:10130"
BrokerID = "9999"
UserID = "test_user"
Password = "test_pass"
UserProductInfo = "test_product"
AuthCode = "test_auth"
AppID = "test_app"

[History]
ParquetPath = "./test_data/parquet"

[Application]
SubList = "rb2505|IC2501"
)");

    Config config(test_config.path_string());
    REQUIRE(config.front_servers().size() == 2);
    REQUIRE(config.front_servers()[0].md_url() == "tcp://server1.com:10131");
    REQUIRE(config.front_servers()[1].md_url() == "tcp://server2.com:10131");
    REQUIRE(config.subscription_list() == "rb2505|IC2501");

    TempConfigFile mismatch_config(R"(
[[Front]]
MD_Url = "tcp://server1.com:10131"
TD_Url = "tcp://server1.com:10130"
BrokerID = "9999"
UserID = "account_a"
Password = "test_pass"
UserProductInfo = "test_product"
AuthCode = "test_auth"
AppID = "test_app"

[[Front]]
MD_Url = "tcp://server2.com:10131"
TD_Url = "tcp://server2.com:10130"
BrokerID = "9999"
UserID = "account_b"
Password = "test_pass"
UserProductInfo = "test_product"
AuthCode = "test_auth"
AppID = "test_app"

[History]
ParquetPath = "./test_data/parquet"
)");
    REQUIRE_THROWS_AS(Config(mismatch_config.path_string()), ConfigException);
}

TEST_CASE("Config supports environment variable credential overrides", "[config][env]")
{
    ScopedEnvOverrides env_guard(
        {"CFMDC_BROKER_ID", "CFMDC_USER_ID", "CFMDC_PASSWORD", "CFMDC_AUTH_CODE", "CFMDC_APP_ID"});
    env_guard.unset("CFMDC_BROKER_ID");
    env_guard.unset("CFMDC_USER_ID");
    env_guard.unset("CFMDC_PASSWORD");
    env_guard.unset("CFMDC_AUTH_CODE");
    env_guard.unset("CFMDC_APP_ID");

    SECTION("Non-empty environment variables override TOML values including omitted/empty keys")
    {
        TempConfigFile test_config(R"(
[Front]
MD_Url = "tcp://test.com:10131"
TD_Url = "tcp://test.com:10130"
BrokerID = ""
UserProductInfo = "test_product"
AuthCode = ""

[History]
ParquetPath = "./data/parquet"
)");

        env_guard.set("CFMDC_BROKER_ID", "8888");
        env_guard.set("CFMDC_USER_ID", "env_user");
        env_guard.set("CFMDC_PASSWORD", "env_secret_pw");
        env_guard.set("CFMDC_AUTH_CODE", "env_auth");
        env_guard.set("CFMDC_APP_ID", "env_app");

        Config config(test_config.path_string());
        REQUIRE(config.front_servers().size() == 1);
        const auto &server = config.front_servers()[0];
        REQUIRE(server.broker_id() == "8888");
        REQUIRE(server.user_id() == "env_user");
        REQUIRE(server.password() == "env_secret_pw");
        REQUIRE(server.auth_code() == "env_auth");
        REQUIRE(server.app_id() == "env_app");
    }

    SECTION("Missing or blank environment variables fall back to TOML values")
    {
        TempConfigFile test_config(R"(
[Front]
MD_Url = "tcp://test.com:10131"
TD_Url = "tcp://test.com:10130"
BrokerID = "toml_broker"
UserID = "toml_user"
Password = "toml_password"
UserProductInfo = "test_product"
AuthCode = "toml_auth"
AppID = "toml_app"

[History]
ParquetPath = "./data/parquet"
)");

        env_guard.set("CFMDC_BROKER_ID", "   ");
        env_guard.set("CFMDC_USER_ID", "\t ");
        env_guard.set("CFMDC_PASSWORD", "  \t");
        env_guard.set("CFMDC_AUTH_CODE", " ");
        env_guard.set("CFMDC_APP_ID", "\n");

        Config config_blank(test_config.path_string());
        REQUIRE(config_blank.front_servers()[0].broker_id() == "toml_broker");
        REQUIRE(config_blank.front_servers()[0].user_id() == "toml_user");
        REQUIRE(config_blank.front_servers()[0].password() == "toml_password");
        REQUIRE(config_blank.front_servers()[0].auth_code() == "toml_auth");
        REQUIRE(config_blank.front_servers()[0].app_id() == "toml_app");
    }
}

TEST_CASE("Config resolves ParquetPath placeholders and validates trading_day unconditionally", "[config]")
{
    TempConfigFile test_config(R"(
[Front]
MD_Url = "tcp://test.com:10131"
TD_Url = "tcp://test.com:10130"
BrokerID = "9999"
UserID = "test_user"
Password = "test_pass"
UserProductInfo = "test_product"
AuthCode = "test_auth"
AppID = "test_app"

[History]
ParquetPath = "./data/{year}/{month}/parquet/{tradingday}_{day}"
)");

    Config config(test_config.path_string());
    REQUIRE(config.parquet_path("20250110").generic_string() == "./data/2025/01/parquet/20250110_10");

    for (const std::string bad_day : {"", "2025011", "202501101", "2025-01-10", "abcd1234", "../20250"})
    {
        REQUIRE_THROWS_AS(config.parquet_path(bad_day), ConfigException);
    }
}

TEST_CASE("Config validates InitTimeout, DisconnectTimeout, WorkerThreadCore, IncludeOptions, and FilterUpdateTime",
          "[config]")
{
    SECTION("Defaults when Application section is missing")
    {
        TempConfigFile test_config(R"(
[Front]
MD_Url = "tcp://test.com:10131"
TD_Url = "tcp://test.com:10130"
BrokerID = "9999"
UserID = "test_user"
Password = "test_pass"
UserProductInfo = "test_product"
AuthCode = "test_auth"
AppID = "test_app"

[History]
ParquetPath = "./data/parquet"
)");

        Config config(test_config.path_string());
        REQUIRE(config.init_timeout() == 60);
        REQUIRE(config.disconnect_timeout() == 60);
        REQUIRE(config.flow_path().generic_string() == "./flow");
        REQUIRE(config.subscription_list() == "null");
        REQUIRE(config.worker_thread_core() == -1);
        REQUIRE(config.include_options() == false);
        REQUIRE(config.filter_update_time() == true);
        REQUIRE(config.parquet_row_group_size() == 200000);
    }

    SECTION("Explicit Application options including DisconnectTimeout=0 and FilterUpdateTime=false")
    {
        TempConfigFile test_config(R"(
[Front]
MD_Url = "tcp://test.com:10131"
TD_Url = "tcp://test.com:10130"
BrokerID = "9999"
UserID = "test_user"
Password = "test_pass"
UserProductInfo = "test_product"
AuthCode = "test_auth"
AppID = "test_app"

[History]
ParquetPath = "./data/parquet"
ParquetRowGroupSize = 4096

[Application]
FlowPath = "./custom-flow"
InitTimeout = 90
DisconnectTimeout = 0
SubList = "rb2505|IC2501"
IncludeOptions = true
FilterUpdateTime = false
WorkerThreadCore = "AuTo"
)");

        Config config(test_config.path_string());
        REQUIRE(config.flow_path().generic_string() == "./custom-flow");
        REQUIRE(config.init_timeout() == 90);
        REQUIRE(config.disconnect_timeout() == 0);
        REQUIRE(config.subscription_list() == "rb2505|IC2501");
        REQUIRE(config.include_options() == true);
        REQUIRE(config.filter_update_time() == false);
        REQUIRE(config.worker_thread_core() == -2);
        REQUIRE(config.parquet_row_group_size() == 4096);
    }

    SECTION("Invalid DisconnectTimeout values fail validation")
    {
        for (const std::string_view value : {"-1", "-99", "3601", "\"60\"", "10.5", "false"})
        {
            TempConfigFile bad_cfg(std::format(R"(
[Front]
MD_Url = "tcp://test.com:10131"
TD_Url = "tcp://test.com:10130"
BrokerID = "9999"
UserID = "test_user"
Password = "test_pass"
UserProductInfo = "test_product"
AuthCode = "test_auth"
AppID = "test_app"

[History]
ParquetPath = "./data/parquet"

[Application]
DisconnectTimeout = {}
)",
                                               value));
            REQUIRE_THROWS_AS(Config(bad_cfg.path_string()), ConfigException);
        }
    }

    SECTION("Invalid FilterUpdateTime values fail validation")
    {
        for (const std::string_view bad_val : {"\"true\"", "\"false\"", "1", "0"})
        {
            TempConfigFile bad_opt(std::format(R"(
[Front]
MD_Url = "tcp://test.com:10131"
TD_Url = "tcp://test.com:10130"
BrokerID = "9999"
UserID = "test_user"
Password = "test_pass"
UserProductInfo = "test_product"
AuthCode = "test_auth"
AppID = "test_app"

[History]
ParquetPath = "./data/parquet"

[Application]
FilterUpdateTime = {}
)",
                                               bad_val));
            REQUIRE_THROWS_AS(Config(bad_opt.path_string()), ConfigException);
        }
    }

    SECTION("Invalid WorkerThreadCore or ParquetRowGroupSize throws ConfigException")
    {
        for (const std::string_view value : {"\"atuo\"", "\"\"", "-2", "-99", "1.5", "true"})
        {
            TempConfigFile bad_worker(std::format(R"(
[Front]
MD_Url = "tcp://test.com:10131"
TD_Url = "tcp://test.com:10130"
BrokerID = "9999"
UserID = "test_user"
Password = "test_pass"
UserProductInfo = "test_product"
AuthCode = "test_auth"
AppID = "test_app"

[History]
ParquetPath = "./data/parquet"

[Application]
WorkerThreadCore = {}
)",
                                                  value));
            REQUIRE_THROWS_AS(Config(bad_worker.path_string()), ConfigException);
        }

        TempConfigFile bad_rg(R"(
[Front]
MD_Url = "tcp://test.com:10131"
TD_Url = "tcp://test.com:10130"
BrokerID = "9999"
UserID = "test_user"
Password = "test_pass"
UserProductInfo = "test_product"
AuthCode = "test_auth"
AppID = "test_app"

[History]
ParquetPath = "./data/parquet"
ParquetRowGroupSize = 0
)");
        REQUIRE_THROWS_AS(Config(bad_rg.path_string()), ConfigException);
    }
}
