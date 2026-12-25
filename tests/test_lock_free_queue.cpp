#include <atomic>
#include <catch2/catch_message.hpp>
#include <catch2/catch_test_macros.hpp>
#include <chrono>
#include <cstdint>
#include <thread>

#include "cfmdc/types/MarketTick.h"
#include "cfmdc/utils/LockFreeQueue.h"

using namespace cfmdc;

TEST_CASE("LockFreeQueue basic operations and zero-copy try_emplace", "[lockfreequeue]")
{
    LockFreeQueue<int, 8> queue;

    SECTION("Initial state")
    {
        REQUIRE(queue.empty());
        REQUIRE(queue.size() == 0);
    }

    SECTION("Enqueue, try_emplace, and dequeue")
    {
        REQUIRE(queue.try_enqueue(1));
        REQUIRE(queue.try_emplace([](int &slot) noexcept { slot = 2; }));
        REQUIRE(queue.try_enqueue(3));

        REQUIRE_FALSE(queue.empty());
        REQUIRE(queue.size() == 3);

        int value = 0;
        REQUIRE(queue.try_dequeue(value));
        REQUIRE(value == 1);
        REQUIRE(queue.try_dequeue(value));
        REQUIRE(value == 2);
        REQUIRE(queue.try_dequeue(value));
        REQUIRE(value == 3);
        REQUIRE(queue.empty());
    }

    SECTION("Queue full tracks overflow on both try_enqueue and try_emplace")
    {
        for (int i = 0; i < 8; ++i)
        {
            REQUIRE(queue.try_enqueue(i));
        }

        REQUIRE(queue.size() == queue.capacity());
        REQUIRE_FALSE(queue.try_enqueue(999));
        REQUIRE_FALSE(queue.try_emplace([](int &slot) noexcept { slot = 888; }));
        REQUIRE(queue.overflow_count() == 2);
        queue.reset_overflow_count();
        REQUIRE(queue.overflow_count() == 0);
    }

    SECTION("Overflow counter is separated onto its own cache line")
    {
        REQUIRE(sizeof(LockFreeQueue<int, 8>) >= 512);
    }

    SECTION("Zero-copy front and pop")
    {
        REQUIRE(queue.try_enqueue(10));
        REQUIRE(queue.try_enqueue(20));

        int *first = queue.front();
        REQUIRE(first != nullptr);
        REQUIRE(*first == 10);
        queue.pop();

        int *second = queue.front();
        REQUIRE(second != nullptr);
        REQUIRE(*second == 20);
        queue.pop();

        REQUIRE(queue.front() == nullptr);
        REQUIRE(queue.empty());
    }
}

TEST_CASE("LockFreeQueue thread safety (SPSC)", "[lockfreequeue][concurrency]")
{
    LockFreeQueue<int, 1024> queue;
    constexpr int num_items = 250000;
    std::atomic<bool> done{false};
    std::atomic<bool> sequence_valid{true};

    std::thread producer([&]() {
        for (int i = 0; i < num_items; ++i)
        {
            while (!queue.try_emplace([i](int &slot) noexcept { slot = i; }))
            {
                std::this_thread::yield();
            }
        }
        done.store(true);
    });

    std::thread consumer([&]() {
        int count = 0;
        int value = 0;
        while (count < num_items)
        {
            if (queue.try_dequeue(value))
            {
                if (value != count)
                {
                    sequence_valid.store(false, std::memory_order_relaxed);
                }
                ++count;
            }
            else
            {
                std::this_thread::yield();
            }
        }
    });

    producer.join();
    consumer.join();

    REQUIRE(queue.empty());
    REQUIRE(done.load());
    REQUIRE(sequence_valid.load());
}

TEST_CASE("LockFreeQueue supports in-place MarketTick::populate_from_ctp", "[lockfreequeue][market_tick]")
{
    LockFreeQueue<MarketTick, 16> queue;

    CThostFtdcDepthMarketDataField raw{};
    safe_strcpy(raw.InstrumentID, "rb2505");
    safe_strcpy(raw.UpdateTime, "09:30:00");
    raw.LastPrice = 3500.5;
    raw.Volume = 123;

    REQUIRE(queue.try_emplace([&raw](MarketTick &slot) noexcept { MarketTick::populate_from_ctp(slot, raw); }));

    MarketTick *front = queue.front();
    REQUIRE(front != nullptr);
    REQUIRE(std::string(front->instrument_id) == "rb2505");
    REQUIRE(front->last_price == 3500.5);
    REQUIRE(front->volume == 123);
    queue.pop();
    REQUIRE(queue.empty());
}
