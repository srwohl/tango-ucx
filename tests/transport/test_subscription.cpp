// SPDX-FileCopyrightText: 2026 Copyright contributors to the tango-ucx project
// SPDX-License-Identifier: LGPL-3.0-or-later
#include "fixtures/pair.h"
#include <catch2/catch_test_macros.hpp>
#include <tango-ucx/testing.h>

#include <poll.h>
#include <thread>

using namespace TangoUcx;
using namespace std::chrono_literals;
using testing::Delivery;

TEST_CASE("a held batch keeps its host storage alive after close")
{
    Publisher publisher(test::small_description(), test::small_limits());
    auto sub = testing::subscribe(publisher, Delivery::Every, test::small_options());
    test::publish_one(publisher, std::byte{0x6d});
    auto batch = sub.read(test::deadline());
    REQUIRE(batch);
    REQUIRE(batch->frames() == 1);
    auto *payload = static_cast<const std::byte *>(batch->payload());
    REQUIRE(payload);
    CHECK(payload[0] == std::byte{0x6d});
    sub.close(test::deadline());
    CHECK(payload[0] == std::byte{0x6d});
    batch.reset();
    publisher.finish();
}

TEST_CASE("batches are cut at their size, at the ring's wrap, after max_wait and at End")
{
    Publisher publisher({Element::U8, {64 << 10}, 8, "<u8"}, test::small_limits(1));
    auto options = SubscriptionOptions{.budget = 672ull << 10, .batch = 4, .max_wait = 1s};
    auto sub = testing::subscribe(publisher, Delivery::Every, options);
    REQUIRE(test::eventually([&] { return sub.health().slots_free == 8; })); // the ring's depth
    std::uint64_t next = 0;
    // size; max_wait; the wrap at slot 8, then max_wait; End
    for(auto [publish, sizes] : {std::pair{4, std::vector{4}}, {3, {3}}, {3, {1, 2}}, {2, {2}}})
    {
        for(int i = 0; i < publish; ++i)
            test::publish_one(publisher);
        if(next == 10)
            publisher.finish();
        for(auto size : sizes)
        {
            auto batch = sub.read(test::deadline());
            REQUIRE(batch);
            CHECK(batch->frames() == std::size_t(size));
            for(std::size_t i = 0; i < batch->frames(); ++i)
                CHECK(batch->index(i) == next++);
        }
    }
    CHECK_FALSE(sub.read(test::deadline()));
    CHECK(sub.outcome() == Outcome::End);
    sub.close(test::deadline());
}

// Waiting out max_wait would hold the device for nothing: no frame can follow until a batch is
// released.
TEST_CASE("a short batch does not wait out max_wait when every row of the ring is in use")
{
    Publisher publisher({Element::U8, {64 << 10}, 8, "<u8"}, test::small_limits(1));
    auto options = SubscriptionOptions{.budget = 672ull << 10, .batch = 4, .max_wait = 2s};
    auto sub = testing::subscribe(publisher, Delivery::Every, options);
    REQUIRE(test::eventually([&] { return sub.health().slots_free == 8; }));
    auto read = [&](std::size_t frames)
    {
        auto batch = sub.read(test::deadline());
        REQUIRE(batch);
        CHECK(batch->frames() == frames);
        return std::move(*batch);
    };
    test::publish_one(publisher);
    read(1); // after max_wait; released, so the rows in use no longer start at the ring's front
    for(int i = 0; i < 4; ++i)
        test::publish_one(publisher);
    auto second = read(4);
    for(int i = 0; i < 3; ++i)
        test::publish_one(publisher);
    auto third = read(3);         // cut at the wrap
    test::publish_one(publisher); // in the last free row, at the ring's front
    auto start = std::chrono::steady_clock::now();
    auto fourth = read(1);
    CHECK(std::chrono::steady_clock::now() - start < 1s);
}

TEST_CASE("a latest batch is replaced only while it is unread")
{
    Publisher publisher(test::small_description(), test::small_limits(1));
    auto sub = testing::subscribe(publisher, Delivery::Latest, test::small_options());
    test::publish_one(publisher, std::byte{1});
    auto held = sub.read(test::deadline());
    REQUIRE(held);
    for(std::uint64_t i : {2, 3}) // each is received, and each replaces the one before it unread
    {
        test::publish_one(publisher, std::byte(i));
        REQUIRE(test::eventually([&] { return sub.health().frames == i; }));
    }
    auto newest = sub.read(test::deadline());
    REQUIRE(newest);
    CHECK(newest->index(0) == 2);
    CHECK_FALSE(sub.read(std::chrono::steady_clock::now() + 100ms));
    CHECK(static_cast<const std::uint8_t *>(held->payload())[0] == 1);
    sub.close(test::deadline());
}

TEST_CASE("a copy holds no receive slots")
{
    Publisher publisher(test::small_description(), test::small_limits(1));
    auto sub = testing::subscribe(publisher, Delivery::Every, test::small_options());
    test::publish_one(publisher, std::byte{0x77});
    auto batch = sub.read(test::deadline());
    REQUIRE(batch);
    auto copy = batch->copy();
    batch.reset();
    CHECK(test::eventually([&] { return sub.health().slots_held == 0; }));
    CHECK(copy.frames() == 1);
    CHECK(copy.index(0) == 0);
    CHECK(static_cast<const std::uint8_t *>(copy.payload())[127] == 0x77);
    sub.close(test::deadline());
}

TEST_CASE("frames arriving while a subscription closes are ignored, and nothing counts failed")
{
    Publisher publisher(test::small_description(), test::small_limits(1));
    auto sub = testing::subscribe(publisher, Delivery::Every, test::small_options());
    publisher.ucx_start();
    std::jthread device(
        [&](std::stop_token stop)
        {
            while(!stop.stop_requested())
                if(auto slot = publisher.acquire(std::chrono::steady_clock::now() + 10ms))
                    std::move(*slot).publish();
        });
    for(int i = 0; i < 20; ++i)
        CHECK(sub.read(test::deadline()));
    sub.close(test::deadline());
    CHECK(sub.outcome() == Outcome::Cancelled);
    CHECK(test::eventually([&] { return publisher.health().every == 0; }));
    CHECK(publisher.health().failed_every == 0);
}

TEST_CASE("a publisher that closes tells its subscriptions why they end")
{
    std::optional<Publisher> publisher(std::in_place, test::small_description(),
                                       test::small_limits(1));
    auto sub = testing::subscribe(*publisher, Delivery::Every, test::small_options(), 0,
                                  testing::Close::Lost);
    SECTION("destroyed")
    {
        publisher.reset();
    }
    SECTION("assigned over")
    {
        *publisher = Publisher(test::small_description(), test::small_limits(1));
    }
    CHECK_FALSE(sub.read(test::deadline()));
    CHECK(sub.outcome() == Outcome::Failed);
    CHECK(sub.health().failure == "the publisher closed");
}

TEST_CASE("a subscription that is assigned over closes as a destroyed one does")
{
    Publisher publisher(test::small_description(), test::small_limits(1));
    auto sub = testing::subscribe(publisher, Delivery::Every, test::small_options());
    sub = Subscription();
    // one row: this Open would be refused if the session were still open
    CHECK_NOTHROW(testing::subscribe(publisher, Delivery::Every, test::small_options())
                      .close(test::deadline()));
}

namespace
{
bool readable(int fd, std::chrono::milliseconds wait = 0ms)
{
    pollfd p{fd, POLLIN, 0};
    return ::poll(&p, 1, int(wait.count())) == 1;
}
} // namespace

TEST_CASE("a subscription's fd is readable while it holds a batch or an outcome")
{
    Publisher publisher(test::small_description(), test::small_limits(2));
    auto watched = testing::subscribe(publisher, testing::Delivery::Every, test::small_options());
    auto late = testing::subscribe(publisher, testing::Delivery::Every, test::small_options());
    CHECK_FALSE(readable(watched.fd()));
    test::publish_one(publisher);
    CHECK(readable(watched.fd(), 5000ms));
    REQUIRE(watched.read(test::deadline()));
    CHECK_FALSE(readable(watched.fd()));
    publisher.finish();
    CHECK(readable(watched.fd(), 5000ms)); // the outcome, for a caller that polls
    // What was queued before the first fd() counts.
    REQUIRE(test::eventually([&] { return late.health().frames == 1; }));
    CHECK(readable(late.fd()));
}

TEST_CASE("a deadline that has passed still gives what is queued, and never waits")
{
    Publisher publisher(test::small_description(), test::small_limits(1));
    auto sub = testing::subscribe(publisher, testing::Delivery::Every, test::small_options());
    auto past = std::chrono::steady_clock::now() - 1s;
    auto quick = [](auto call)
    {
        auto start = std::chrono::steady_clock::now();
        auto got = call();
        CHECK(std::chrono::steady_clock::now() - start < 1s);
        return got;
    };
    publisher.ucx_start();
    std::optional<Slot> slot;
    REQUIRE(test::eventually(
        [&] { return (slot = quick([&] { return publisher.acquire(past); })).has_value(); }));
    std::move(*slot).publish();
    REQUIRE(test::eventually([&] { return sub.health().frames == 1; }));
    CHECK(quick([&] { return sub.read(past); }));
    CHECK_FALSE(quick([&] { return sub.read(past); }));
}

// A Credit counts frames from the oldest, so a batch released out of order frees no room.
TEST_CASE("the device waits while the oldest batch is held, whatever order the others go in")
{
    constexpr auto quiet = 200ms; // the bound of the negative check
    Publisher publisher(test::small_description(), test::small_limits(1));
    auto options = test::small_options();
    options.budget = 128ull << 10; // a small ring
    auto sub = testing::subscribe(publisher, testing::Delivery::Every, options);
    publisher.ucx_start();
    std::vector<Batch> held;
    while(auto slot = publisher.acquire(std::chrono::steady_clock::now() + quiet))
    {
        std::move(*slot).publish();
        auto batch = sub.read(test::deadline());
        REQUIRE(batch);
        held.push_back(std::move(*batch));
    }
    REQUIRE(held.size() >= 3);
    CHECK(test::eventually([&] { return publisher.health().pressure; }));
    held.erase(held.begin() + 1, held.end());
    CHECK_FALSE(publisher.acquire(std::chrono::steady_clock::now() + quiet));
    held.clear();
    CHECK(publisher.acquire(test::deadline()));
}
