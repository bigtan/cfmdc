#pragma once

#include <atomic>
#include <chrono>
#include <mutex>
#include <optional>

namespace cfmdc
{

/// @brief Tracks mid-session market-data front disconnections and enforces an optional recovery deadline.
/// @details Preserves single-front primary-backup priority at startup while ensuring that if the active
///          front dies or gets stuck in unauthenticated TCP reconnect loops mid-session, the process
///          flushes/closes its Parquet file cleanly and exits so the supervisor fails over to a backup front.
class ReconnectTracker
{
  public:
    using clock = std::chrono::steady_clock;

    explicit ReconnectTracker(std::chrono::seconds timeout = std::chrono::seconds(60)) noexcept
        : timeout_(timeout > std::chrono::seconds::zero() ? timeout : std::chrono::seconds::zero())
    {
    }

    ReconnectTracker(const ReconnectTracker &) = delete;
    ReconnectTracker &operator=(const ReconnectTracker &) = delete;

    /// @brief Arm mid-session disconnect tracking once initial startup login has succeeded
    void arm(clock::time_point now = clock::now()) noexcept
    {
        std::lock_guard lock(mutex_);
        armed_ = true;
        disconnected_since_.reset();
        (void)now;
    }

    /// @brief Record a front disconnection (preserves earliest timestamp across repeated flaps)
    void on_disconnected(clock::time_point now = clock::now()) noexcept
    {
        std::lock_guard lock(mutex_);
        if (!armed_ || timed_out_.load(std::memory_order_relaxed))
        {
            return;
        }
        if (!disconnected_since_.has_value())
        {
            disconnected_since_ = now;
        }
    }

    /// @brief Record a failed login attempt after reconnection so TCP-alive/login-broken states also time out
    void on_login_failed(clock::time_point now = clock::now()) noexcept
    {
        on_disconnected(now);
    }

    /// @brief Record a successful login after reconnection, clearing the outage timer
    /// @return Outage duration if recovering from a tracked disconnect, or std::nullopt otherwise
    std::optional<std::chrono::milliseconds> on_login_succeeded(clock::time_point now = clock::now()) noexcept
    {
        std::lock_guard lock(mutex_);
        if (!armed_ || !disconnected_since_.has_value())
        {
            return std::nullopt;
        }
        const auto duration = std::chrono::duration_cast<std::chrono::milliseconds>(now - *disconnected_since_);
        disconnected_since_.reset();
        return duration < std::chrono::milliseconds::zero() ? std::chrono::milliseconds::zero() : duration;
    }

    /// @brief Poll from the main health-check loop to detect whether the outage exceeded timeout
    /// @param should_stop When true, cancels active outage tracking cleanly without marking fatal timeout
    /// @param now Current steady_clock timestamp (injectable for deterministic unit tests)
    /// @return true if the session has exceeded the configured disconnect timeout
    bool poll_timeout(bool should_stop = false, clock::time_point now = clock::now()) noexcept
    {
        std::lock_guard lock(mutex_);
        if (should_stop)
        {
            disconnected_since_.reset();
            return timed_out_.load(std::memory_order_relaxed);
        }

        if (timed_out_.load(std::memory_order_relaxed))
        {
            return true;
        }

        if (!armed_ || timeout_ <= std::chrono::seconds::zero() || !disconnected_since_.has_value())
        {
            return false;
        }

        if (now - *disconnected_since_ >= timeout_)
        {
            timed_out_.store(true, std::memory_order_release);
            return true;
        }

        return false;
    }

    bool has_timed_out() const noexcept
    {
        return timed_out_.load(std::memory_order_acquire);
    }

    bool is_disconnected() const noexcept
    {
        std::lock_guard lock(mutex_);
        return disconnected_since_.has_value();
    }

    std::chrono::seconds timeout() const noexcept
    {
        return timeout_;
    }

  private:
    std::chrono::seconds timeout_{std::chrono::seconds(60)};
    mutable std::mutex mutex_;
    bool armed_{false};
    std::optional<clock::time_point> disconnected_since_;
    std::atomic<bool> timed_out_{false};
};

} // namespace cfmdc
