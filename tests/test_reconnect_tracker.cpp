#include <catch2/catch_test_macros.hpp>
#include <chrono>
#include <stdexcept>
#include <string>
#include <unordered_map>
#include <vector>

#include "cfmdc/core/ReconnectTracker.h"
#include "cfmdc/core/TraderSpi.h"

using namespace cfmdc;
using namespace std::chrono_literals;

TEST_CASE("ReconnectTracker enforces mid-session disconnect timeout for supervisor failover", "[reconnect]")
{
    const auto t0 = ReconnectTracker::clock::now();

    SECTION("Unarmed tracker ignores pre-initialization disconnects")
    {
        ReconnectTracker tracker(10s);
        tracker.on_disconnected(t0);
        REQUIRE_FALSE(tracker.is_disconnected());
        REQUIRE_FALSE(tracker.poll_timeout(false, t0 + 30s));
        REQUIRE_FALSE(tracker.has_timed_out());
    }

    SECTION("Transient disconnect recovers on login and reports outage duration")
    {
        ReconnectTracker tracker(60s);
        tracker.arm(t0);

        tracker.on_disconnected(t0 + 5s);
        REQUIRE(tracker.is_disconnected());
        REQUIRE_FALSE(tracker.poll_timeout(false, t0 + 64s));

        const auto outage = tracker.on_login_succeeded(t0 + 12s);
        REQUIRE(outage.has_value());
        REQUIRE(*outage == 7000ms);
        REQUIRE_FALSE(tracker.is_disconnected());
        REQUIRE_FALSE(tracker.poll_timeout(false, t0 + 100s));
        REQUIRE_FALSE(tracker.has_timed_out());
    }

    SECTION("Repeated disconnect/login-failure flaps preserve earliest outage timestamp and time out on schedule")
    {
        ReconnectTracker tracker(30s);
        tracker.arm(t0);

        // First disconnect at t0 + 10s -> deadline is t0 + 40s
        tracker.on_disconnected(t0 + 10s);
        REQUIRE_FALSE(tracker.poll_timeout(false, t0 + 25s));

        // Repeated TCP flaps and failed logins must NOT push deadline past t0 + 40s
        tracker.on_disconnected(t0 + 26s);
        tracker.on_login_failed(t0 + 35s);
        REQUIRE_FALSE(tracker.poll_timeout(false, t0 + 39s));

        REQUIRE(tracker.poll_timeout(false, t0 + 40s));
        REQUIRE(tracker.has_timed_out());

        // Timeout is terminal once triggered
        REQUIRE(tracker.poll_timeout(false, t0 + 45s));
    }

    SECTION("TCP reconnect followed by login rejection triggers timeout even without another disconnect")
    {
        ReconnectTracker tracker(20s);
        tracker.arm(t0);

        tracker.on_login_failed(t0 + 2s);
        REQUIRE(tracker.is_disconnected());
        REQUIRE_FALSE(tracker.poll_timeout(false, t0 + 21s));
        REQUIRE(tracker.poll_timeout(false, t0 + 22s));
        REQUIRE(tracker.has_timed_out());
    }

    SECTION("DisconnectTimeout = 0 disables timeout termination")
    {
        ReconnectTracker tracker(0s);
        tracker.arm(t0);
        tracker.on_disconnected(t0);
        REQUIRE(tracker.is_disconnected());
        REQUIRE_FALSE(tracker.poll_timeout(false, t0 + 3600s));
        REQUIRE_FALSE(tracker.has_timed_out());
    }

    SECTION("Stopping cancels active outage wait without marking fatal timeout")
    {
        ReconnectTracker tracker(10s);
        tracker.arm(t0);
        tracker.on_disconnected(t0);
        REQUIRE_FALSE(tracker.poll_timeout(true, t0 + 50s));
        REQUIRE_FALSE(tracker.has_timed_out());
        REQUIRE_FALSE(tracker.is_disconnected());
    }
}

TEST_CASE("parse_subscription_list_string and resolve_catalog_instruments filter and validate catalog",
          "[trader][catalog]")
{
    SECTION("Subscription list string parsing")
    {
        REQUIRE(parse_subscription_list_string("").empty());
        REQUIRE(parse_subscription_list_string("null").empty());
        REQUIRE(parse_subscription_list_string("rb2505|IC2501") == std::vector<std::string>{"rb2505", "IC2501"});
        REQUIRE(parse_subscription_list_string("|rb2505||ag2506|") == std::vector<std::string>{"rb2505", "ag2506"});
    }

    std::unordered_map<std::string, TThostFtdcProductClassType> catalog{
        {"rb2505", THOST_FTDC_PC_Futures},
        {"IF2506", THOST_FTDC_PC_Futures},
        {"IO2506-C-3800", THOST_FTDC_PC_SpotOption},
        {"m2505-P-3000", THOST_FTDC_PC_Options},
        {"SP rb2505&rb2509", THOST_FTDC_PC_Combination},
    };

    SECTION("Full-market resolution filters options based on include_options")
    {
        const auto futures_only = resolve_catalog_instruments(catalog, {}, false);
        REQUIRE(futures_only == std::vector<std::string>{"IF2506", "rb2505"});

        const auto with_options = resolve_catalog_instruments(catalog, {}, true);
        REQUIRE(with_options == std::vector<std::string>{"IF2506", "IO2506-C-3800", "m2505-P-3000", "rb2505"});
    }

    SECTION("Explicit subscription list deduplicates in order and allows any valid catalog instrument")
    {
        const auto explicit_list =
            resolve_catalog_instruments(catalog, {"rb2505", "IO2506-C-3800", "rb2505", "SP rb2505&rb2509"}, false);
        REQUIRE(explicit_list == std::vector<std::string>{"rb2505", "IO2506-C-3800", "SP rb2505&rb2509"});
    }

    SECTION("Missing requested instruments throw descriptive runtime_error")
    {
        REQUIRE_THROWS_AS(resolve_catalog_instruments(catalog, {"rb2505", "NO_SUCH_ID"}, true), std::runtime_error);
    }
}
