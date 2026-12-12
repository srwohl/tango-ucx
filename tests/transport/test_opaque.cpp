// SPDX-FileCopyrightText: 2026 Copyright contributors to the tango-ucx project
// SPDX-License-Identifier: LGPL-3.0-or-later
#include "fixtures/pair.h"
#include <catch2/catch_test_macros.hpp>
#include <catch2/generators/catch_generators.hpp>
#include <catch2/matchers/catch_matchers_string.hpp>
#include <tango-ucx/testing.h>

#include <cstdlib>
#include <cstring>
#include <deque>
#include <future>
#include <optional>
#include <random>
#include <thread>

using namespace TangoUcx;
using namespace std::chrono_literals;

namespace
{
constexpr std::uint64_t k_max = 1ull << 20;
PublisherLimits limits(std::uint32_t sessions = 1)
{
    auto l = test::small_limits(sessions);
    l.budget = 16ull << 20;
    return l;
}
SubscriptionOptions options(std::uint64_t budget = 8ull << 20, std::uint32_t batch = 1)
{
    auto o = test::small_options();
    o.budget = budget;
    o.batch = batch;
    return o;
}
Subscription join(Publisher &publisher, Delivery delivery, SubscriptionOptions o)
{
    o.delivery = delivery;
    return testing::subscribe(publisher, std::move(o));
}
// The length of frame i: 1 to 64 KiB, the fixture's maximum, in no order.
std::size_t length(std::uint64_t i)
{
    return 1 + std::size_t(i * 2654435761u % (64 << 10));
}
Deadline soon()
{
    return std::chrono::steady_clock::now() + 1s;
}
} // namespace

TEST_CASE("opaque frames of 1 byte, an eager size, a rendezvous size and the maximum keep every "
          "byte and their records")
{
    Publisher publisher(test::opaque_description(k_max), limits(2));
    auto every = join(publisher, Delivery::Every, options());
    auto fast = options();
    fast.max_rate = 1e6; // faster than a latest session's default on a log
    auto latest = join(publisher, Delivery::Latest, fast);
    CHECK(every.description().max_payload_bytes == k_max);
    CHECK(every.description().shape.empty());
    std::uint64_t index = 0;
    for(std::size_t bytes : {std::size_t(1), std::size_t(1000), std::size_t(300 << 10),
                             std::size_t(k_max), std::size_t(7), std::size_t(k_max - 1)})
    {
        REQUIRE(test::publish_opaque(publisher, bytes, 40 + index));
        for(auto *sub : {&every, &latest})
        {
            auto batch = sub->read(test::deadline());
            REQUIRE(batch);
            REQUIRE(batch->frames() == 1);
            CHECK(batch->index(0) == index);
            CHECK(test::is_opaque_frame(*batch, 0, bytes, 40 + index));
            CHECK_THROWS_AS(batch->payload(), std::logic_error); // no packed array of equal frames
            CHECK_THROWS_AS(batch->payload(1), std::out_of_range);
        }
        ++index;
    }
    publisher.finish();
    CHECK_FALSE(every.read(test::deadline()));
    CHECK(every.outcome() == Outcome::End);
}

TEST_CASE("an opaque frame of zero bytes or over the maximum is refused, and the slot stays held")
{
    Publisher publisher(test::opaque_description(4096), limits());
    auto sub = join(publisher, Delivery::Every, options());
    publisher.ucx_start();
    CHECK_THROWS_AS(publisher.acquire(test::deadline()), std::logic_error); // it needs a size
    auto slot = publisher.acquire(test::deadline(), 4096);
    REQUIRE(slot);
    CHECK(slot->payload().size() == 4096);
    CHECK_THROWS_AS(std::move(*slot).publish_bytes(0), std::invalid_argument);
    CHECK_THROWS_AS(std::move(*slot).publish_bytes(4097), std::invalid_argument);
    CHECK_THROWS_AS(std::move(*slot).publish(), std::logic_error); // it would send the whole slot
    CHECK_FALSE(sub.read(std::chrono::steady_clock::now() + 100ms));
    slot->payload()[0] = std::byte{0x42};
    std::move(*slot).publish_bytes(1); // the same slot, still the device's
    auto batch = sub.read(test::deadline());
    REQUIRE(batch);
    CHECK(batch->index(0) == 0); // the refusals used no frame index
    CHECK((batch->payload(0).size() == 1 && batch->payload(0)[0] == std::byte{0x42}));

    auto sized = publisher.acquire(test::deadline(), 100);
    REQUIRE(sized);
    CHECK((sized->payload().size() == 100 && sized->payload_bytes() == 100));
    CHECK_THROWS_AS(std::move(*sized).publish_bytes(101), std::invalid_argument);
    CHECK_THROWS_AS(publisher.acquire(test::deadline(), 0), std::invalid_argument);
    CHECK_THROWS_AS(publisher.acquire(test::deadline(), 4097), std::invalid_argument);
    sized->payload()[99] = std::byte{0x43};
    std::move(*sized).publish_bytes(100);
    batch = sub.read(test::deadline());
    REQUIRE(batch);
    CHECK((batch->index(0) == 1 && batch->payload(0).size() == 100 &&
           batch->payload(0)[99] == std::byte{0x43}));

    Publisher array(test::small_description(), limits());
    array.ucx_start();
    auto fixed = array.acquire(test::deadline());
    REQUIRE(fixed);
    CHECK_THROWS_AS(std::move(*fixed).publish_bytes(128), std::logic_error);
    CHECK_THROWS_AS(array.acquire(test::deadline(), 128), std::logic_error);
}

TEST_CASE("a slot acquired with a size takes only those bytes of the source, and gives them back "
          "when it is dropped")
{
    constexpr std::size_t bytes = 16 << 10;
    Publisher publisher(test::opaque_description(k_max), limits());
    publisher.ucx_start();
    auto brief = [] { return Deadline::clock::now() + 500ms; };
    auto hold = [&](bool sized)
    {
        std::vector<Slot> slots;
        while(auto slot = publisher.acquire(brief(), sized ? bytes : k_max))
            slots.push_back(std::move(*slot));
        return slots.size();
    };
    auto plain = hold(false);
    auto small = hold(true);
    INFO(plain << " slots of the maximum, " << small << " of " << bytes << " bytes");
    CHECK(plain >= 12); // the budget is 16 MiB
    CHECK(small > 3 * plain);
    CHECK(hold(true) == small); // each hold dropped its slots, and their bytes came back
}

TEST_CASE("a claim that waits for room is served before the claims that come after it")
{
    Publisher publisher(test::opaque_description(k_max), limits());
    publisher.ucx_start();
    constexpr std::size_t quarter = k_max / 4;
    std::deque<Slot> held;
    while(auto slot = publisher.acquire(soon(), quarter))
        held.push_back(std::move(*slot));
    std::optional<Slot> first;
    std::jthread waits([&] { first = publisher.acquire(test::deadline(), k_max); });
    // Nothing shows that the claim waits: the sleep only puts it first.
    std::this_thread::sleep_for(100ms);
    held.pop_front(); // room for a quarter, not for the maximum
    CHECK_FALSE(publisher.acquire(Deadline::clock::now() + 300ms, quarter));
    held.clear();
    waits.join();
    CHECK(first);
    CHECK(publisher.acquire(test::deadline(), quarter));
}

namespace
{
// Every slot of `bytes` the publisher grants, or of the maximum when `bytes` is empty.
std::deque<Slot> hold_all(Publisher &publisher, std::optional<std::size_t> bytes)
{
    std::deque<Slot> held;
    auto brief = [] { return Deadline::clock::now() + 500ms; };
    while(auto slot = bytes ? publisher.acquire(brief(), *bytes) : publisher.acquire(brief()))
        held.push_back(std::move(*slot));
    return held;
}
// An acquire with no deadline, on a thread of its own, as a device that must not drop waits.
struct Waiter
{
    std::promise<bool> got;
    std::future<bool> result = got.get_future();
    std::jthread thread;
    Waiter(Publisher &publisher, std::optional<std::size_t> bytes)
        : thread(
              [this, &publisher, bytes]
              {
                  auto slot = bytes ? publisher.acquire(Deadline::max(), *bytes)
                                    : publisher.acquire(Deadline::max());
                  got.set_value(slot.has_value());
              })
    {
    }
    // The sleep only gives the thread time to reach its wait. One that returned fails this.
    bool waits()
    {
        return result.wait_for(100ms) == std::future_status::timeout;
    }
    bool returned_empty()
    {
        return result.wait_for(2s) == std::future_status::ready && !result.get();
    }
};
} // namespace

TEST_CASE("finish or begin wakes every acquire that waits with no deadline, and the next "
          "instance grants")
{
    bool opaque = GENERATE(false, true), begin = GENERATE(false, true);
    INFO((opaque ? "opaque" : "array") << ", " << (begin ? "begin" : "finish"));
    auto description = opaque ? test::opaque_description(k_max) : test::small_description();
    auto size = [&](std::size_t bytes) { return opaque ? std::optional(bytes) : std::nullopt; };
    Publisher publisher(description, limits());
    publisher.ucx_start();
    auto held = hold_all(publisher, size(k_max / 4));
    REQUIRE_FALSE(held.empty());
    Waiter first(publisher, size(k_max));
    REQUIRE(first.waits());
    Waiter second(publisher, size(k_max / 4)); // queued behind the first
    REQUIRE(second.waits());
    std::jthread next;
    if(begin)
        next = std::jthread([&] { publisher.begin(description, test::deadline()); });
    else
        publisher.finish();
    CHECK(first.returned_empty());
    CHECK(second.returned_empty());
    held.clear(); // the old instance ends once its slots are back
    if(!begin)
        return;
    next.join();
    publisher.ucx_start();
    CHECK((opaque ? publisher.acquire(soon(), k_max) : publisher.acquire(soon())));
}

TEST_CASE("a lent ring's opaque slot has the size acquired, and sends that much of the device's "
          "buffer")
{
    auto l = limits();
    l.lend_source = true;
    Publisher publisher(test::opaque_description(), l);
    auto ring = publisher.lent_ring();
    REQUIRE(ring.size() >= 2 * (64 << 10));
    auto sub = join(publisher, Delivery::Every, options());
    publisher.ucx_start();
    CHECK_THROWS_AS(publisher.acquire(test::deadline()), std::logic_error);
    std::atomic<int> back{0};
    for(std::uint64_t i = 0; i < 3; ++i)
    {
        auto bytes = length(i);
        auto buffer = ring.subspan(i % 2 * (64 << 10), bytes);
        for(std::size_t b = 0; b < bytes; ++b)
            buffer[b] = test::opaque_byte(i, b);
        auto slot = publisher.acquire(test::deadline(), bytes);
        REQUIRE(slot);
        CHECK(slot->payload_bytes() == bytes);
        std::memcpy(slot->fields().data(), &i, sizeof(i));
        CHECK_THROWS_AS(std::move(*slot).publish_from(std::uint32_t(i % 2), {}, bytes + 1),
                        std::invalid_argument);
        std::move(*slot).publish_from(std::uint32_t(i % 2), [&] { ++back; }, bytes, i);
        auto batch = sub.read(test::deadline());
        REQUIRE(batch);
        CHECK(test::is_opaque_frame(*batch, 0, bytes, i));
    }
    CHECK(test::eventually([&] { return back == 3; }));
}

TEST_CASE("a latest subscription to an opaque stream skips what its packed ring has no room for")
{
    Publisher publisher(test::opaque_description(), limits());
    auto sub = join(publisher, Delivery::Latest, options(2ull << 20));
    REQUIRE(test::publish_opaque(publisher, 40'000, 0));
    auto held = sub.read(test::deadline());
    REQUIRE(held);
    std::uint64_t sent = 1;
    for(auto end = 4 * (2ull << 20) / (64 << 10); sent < end;
        ++sent) // two budgets' worth: never a wait
        REQUIRE(test::publish_opaque(publisher, length(sent), sent, soon()));
    CHECK(test::eventually([&] { return publisher.health().skipped > 0; }));
    CHECK(publisher.health().pressure == false);
    CHECK(test::is_opaque_frame(*held, 0, 40'000, 0));
    held.reset();
    auto unread = sub.read(test::deadline()); // the newest that landed while the ring had room
    REQUIRE(unread);
    CHECK(test::is_opaque_frame(*unread, 0, length(unread->index(0)), unread->index(0)));
    unread.reset();
    std::optional<Batch> next;
    for(auto until = test::deadline(); !next && std::chrono::steady_clock::now() < until; ++sent)
    {
        REQUIRE(test::publish_opaque(publisher, length(sent), sent));
        next = sub.read(std::chrono::steady_clock::now() + 50ms); // once Credit returned the ring
    }
    REQUIRE(next);
    CHECK(test::is_opaque_frame(*next, 0, length(next->index(0)), next->index(0)));
    CHECK(sub.health().skipped > 0);
}

// A batch the packed ring cannot hold is cut when the ring is full, not after max_wait, and its
// session is not evicted meanwhile.
TEST_CASE(
    "an opaque batch is one run of bytes, cut where the packed ring wraps or is full, and End "
    "follows the last")
{
    std::uint32_t batch_frames = GENERATE(4u, 64u);
    INFO("batches of " << batch_frames);
    auto l = limits();
    l.pressure_timeout = 300ms;
    Publisher publisher(test::opaque_description(), l);
    constexpr std::uint64_t budget = 2ull << 20;
    auto o = options(budget, batch_frames);
    o.max_wait = batch_frames == 4 ? 1s : 30s;
    auto sub = join(publisher, Delivery::Every, o);
    // 64 frames of these never fit the ring, which is smaller than the budget.
    const std::size_t base = batch_frames == 4 ? 21'000 : 46'000;
    auto bytes = [&](std::uint64_t i) { return std::size_t(base + i % 7 * 3'000); };
    const std::uint64_t frames = 3 * budget / (base + 9'000); // three laps at least
    std::jthread device(
        [&]
        {
            for(std::uint64_t i = 0; i < frames; ++i)
                if(!test::publish_opaque(publisher, bytes(i), i))
                    break;
            publisher.finish();
        });
    std::uint64_t next = 0, wraps = 0;
    const std::byte *before = nullptr;
    std::optional<Batch> copy;
    while(auto batch = sub.read(test::deadline()))
    {
        REQUIRE(batch->frames() <= batch_frames);
        if(batch_frames == 64)
            CHECK(batch->frames() < 64);
        for(std::size_t i = 0; i < batch->frames(); ++i, ++next)
        {
            REQUIRE(batch->index(i) == next);
            REQUIRE(test::is_opaque_frame(*batch, i, bytes(next), next));
            if(i) // each frame starts where the one before it ends
                REQUIRE(batch->payload(i).data() == batch->payload(i - 1).data() + bytes(next - 1));
        }
        wraps += batch->payload(0).data() < before;
        before = batch->payload(0).data();
        if(batch->frames() >= 2 && !copy)
            copy = batch->copy();
    }
    CHECK(next == frames);
    CHECK(wraps >= 2);
    CHECK(sub.outcome() == Outcome::End);
    CHECK(publisher.health().failed_every == 0);
    REQUIRE(copy); // a copy is one run too, and held no ring bytes while the rest arrived
    for(std::size_t i = 0; i < copy->frames(); ++i)
    {
        CHECK(test::is_opaque_frame(*copy, i, bytes(copy->index(i)), copy->index(i)));
        if(i)
            CHECK(copy->payload(i).data() ==
                  copy->payload(i - 1).data() + bytes(copy->index(i - 1)));
    }
}

TEST_CASE("an opaque stream refuses what it cannot plan")
{
    using Catch::Matchers::ContainsSubstring;
    auto d = test::opaque_description(9ull << 20);
    Publisher publisher(d, {.budget = 64ull << 20, .max_sessions = 1, .allow_every = true});
    CHECK_THROWS_WITH(join(publisher, Delivery::Every, options(27ull << 20)),
                      ContainsSubstring("needs three frames of 9437184 bytes"));
    CHECK_NOTHROW(join(publisher, Delivery::Every, options(256ull << 20)));
    auto shaped = d;
    shaped.shape = {4};
    CHECK_THROWS_WITH(Publisher(shaped, limits()), ContainsSubstring("has no shape"));
    CHECK_THROWS_WITH(Publisher(test::opaque_description((1ull << 31) + 1), limits()),
                      ContainsSubstring("over 2 GiB"));
    CHECK_THROWS_AS(Publisher(d, {.budget = 8ull << 20, .max_sessions = 1}), std::invalid_argument);
}

TEST_CASE("slots the device holds take no room in a packed ring until they are published")
{
    constexpr std::uint64_t held = 16, bytes = 1000;
    Publisher publisher(test::opaque_description(), limits());
    auto sub =
        join(publisher, Delivery::Every, options(512 << 10)); // the maximum for each would not fit
    publisher.ucx_start();
    std::vector<Slot> slots;
    for(std::uint64_t i = 0; i < held; ++i)
    {
        auto slot = publisher.acquire(soon(), 64 << 10);
        REQUIRE(slot);
        slots.push_back(std::move(*slot));
    }
    for(std::uint64_t i = 0; i < held; ++i)
    {
        auto payload = slots[i].payload();
        for(std::size_t b = 0; b < bytes; ++b)
            payload[b] = test::opaque_byte(i, b);
        std::memcpy(slots[i].fields().data(), &i, sizeof(i));
        std::move(slots[i]).publish_bytes(bytes, i);
    }
    for(std::uint64_t i = 0; i < held; ++i)
    {
        auto batch = sub.read(test::deadline());
        REQUIRE(batch);
        CHECK(test::is_opaque_frame(*batch, 0, bytes, i));
    }
}

TEST_CASE("several producers, random lengths, slots of the maximum and of the length, and batches "
          "released in any order: an every subscriber gets each frame once, whole and in frame "
          "order, and a latest one whole frames only")
{
    constexpr std::uint64_t producers = 4, frames = 3000;
    // Mostly small, one in four the maximum.
    auto length_of = [](std::uint64_t seed)
    {
        auto h = (seed + 1) * 0x9e3779b97f4a7c15ull;
        return std::size_t(h >> 62 ? 1 + (h >> 20) % (8 << 10) : 64 << 10);
    };
    auto seed_of = [](const Batch &batch, std::size_t i)
    {
        std::uint64_t seed;
        std::memcpy(&seed, static_cast<const std::byte *>(batch.records()) + i * 24 + 8, 8);
        return seed;
    };
    auto intact = [&](const Batch &batch)
    {
        for(std::size_t i = 0; i < batch.frames(); ++i)
            if(!test::is_opaque_frame(batch, i, length_of(seed_of(batch, i)), seed_of(batch, i)))
                return false;
        return true;
    };
    auto brief = [] { return Deadline::clock::now() + 50ms; };
    // UCX does not promise that headers arrive in the order sent. With two eager rails over TCP
    // it delivers a small frame while an earlier one is still in fragments. A host with one
    // network device runs one rail both times.
    auto rails = GENERATE(as<std::string>{}, "1", "2");
    INFO((rails.empty() ? "the default transports" : rails + " eager rails over TCP"));
    if(!rails.empty())
    {
        ::setenv("TANGO_UCX_UCX_TLS", "tcp", 1);
        ::setenv("TANGO_UCX_UCX_MAX_EAGER_RAILS", rails.c_str(), 1);
    }
    Publisher publisher(test::opaque_description(), limits(2));
    auto every = join(publisher, Delivery::Every, options(384 << 10, 4));
    auto latest = join(publisher, Delivery::Latest, options(1 << 20));
    ::unsetenv("TANGO_UCX_UCX_TLS");
    ::unsetenv("TANGO_UCX_UCX_MAX_EAGER_RAILS");
    publisher.ucx_start();

    std::atomic<bool> latest_ok{true};
    std::atomic<std::uint64_t> latest_frames{0};
    std::jthread viewer(
        [&](std::stop_token stop)
        {
            while(!stop.stop_requested() && !latest.outcome())
                if(auto batch = latest.read(brief()))
                {
                    latest_ok = latest_ok && intact(*batch);
                    latest_frames += batch->frames();
                }
        });
    // A device waits while the subscriber holds the ring, so each retries its frame.
    std::atomic<std::uint64_t> seeds{0};
    std::vector<std::jthread> devices;
    for(std::uint64_t p = 0; p < producers; ++p)
        devices.emplace_back(
            [&](std::stop_token stop)
            {
                for(std::uint64_t seed; (seed = seeds++) < frames;)
                    while(!stop.stop_requested() &&
                          !test::publish_opaque(publisher, length_of(seed), seed, brief(),
                                                seed % 2 != 0))
                    {
                    }
            });

    std::mt19937_64 random(11);
    std::deque<Batch> held;
    // The first batch is held long: it keeps its bytes while frames of other lengths fill the
    // ring, and the device waits until it is released.
    std::optional<Batch> pinned;
    std::vector<bool> seen(frames);
    std::uint64_t next_index = 0;
    bool whole = true;
    auto until = Deadline::clock::now() + 60s;
    while(next_index < frames)
    {
        REQUIRE(Deadline::clock::now() < until);
        auto batch = every.read(brief());
        if(!batch)
        {
            // The held batches may fill the ring: the oldest pins it, so release that one.
            REQUIRE_FALSE(every.outcome());
            if(pinned)
            {
                whole = whole && intact(*pinned);
                pinned.reset();
            }
            else if(!held.empty())
            {
                whole = whole && intact(held.front());
                held.pop_front();
            }
            continue;
        }
        for(std::size_t i = 0; i < batch->frames(); ++i)
        {
            auto seed = seed_of(*batch, i);
            REQUIRE(seed < frames);
            REQUIRE_FALSE(seen[seed]);
            seen[seed] = true;
            REQUIRE(batch->index(i) == next_index++);
        }
        whole = whole && intact(*batch);
        if(batch->index(0) == 0)
        {
            pinned = std::move(*batch);
            continue;
        }
        held.push_back(std::move(*batch));
        while(held.size() > random() % 6)
        {
            auto victim = held.begin() + std::ptrdiff_t(random() % held.size());
            whole = whole && intact(*victim);
            held.erase(victim);
        }
    }
    for(const auto &batch : held)
        whole = whole && intact(batch);
    held.clear();
    pinned.reset();
    devices.clear();
    publisher.finish();
    CHECK_FALSE(every.read(test::deadline()));
    CHECK(every.outcome() == Outcome::End);
    viewer.join();
    CHECK(whole);
    CHECK(latest_ok);
    INFO("the latest subscriber took " << latest_frames << " of " << frames);
    CHECK(latest_frames > 0);
}

// An every session that reads nothing holds the tail of an opaque series in the log, and with it
// the begin of the next.
TEST_CASE("begin evicts an every session still owed frames, at its deadline or under "
          "pressure_timeout while it waits")
{
    bool by_timeout = GENERATE(false, true);
    INFO((by_timeout ? "pressure_timeout" : "begin's deadline"));
    auto l = limits();
    if(by_timeout)
        l.pressure_timeout = 300ms;
    Publisher publisher(test::opaque_description(), l);
    auto sub = join(publisher, Delivery::Every, options(1ull << 20)); // a ring of about 16 frames
    for(std::uint64_t i = 0; i < 40; ++i)
        REQUIRE(test::publish_opaque(publisher, 60'000, i));
    publisher.finish();
    auto started = std::chrono::steady_clock::now();
    publisher.begin(test::opaque_description(),
                    by_timeout ? test::deadline(30s) : started + 300ms);
    auto waited = std::chrono::steady_clock::now() - started;
    CHECK(waited >= 250ms); // it waited for the session
    CHECK(waited < 5s);
    std::uint64_t received = 0;
    while(auto batch = sub.read(soon()))
        received += batch->frames();
    CHECK(received < 40);
    CHECK(sub.outcome() == Outcome::Failed);
    CHECK_THAT(sub.health().failure, Catch::Matchers::ContainsSubstring("evicted"));
}
