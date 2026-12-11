// SPDX-FileCopyrightText: 2026 Copyright contributors to the tango-ucx project
// SPDX-License-Identifier: LGPL-3.0-or-later
#include "fixtures/fault_adapter.h"
#include <catch2/catch_test_macros.hpp>
#include <catch2/generators/catch_generators.hpp>
#include <catch2/matchers/catch_matchers_string.hpp>

#include <tables.h>

#include <cstdlib>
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
// A subscription to an opaque stream, and the bytes of the packed ring its Open asked for.
struct Opened
{
    Subscription sub;
    std::uint64_t ring = 0;
};
Opened open(Publisher &publisher, bool every, SubscriptionOptions o)
{
    auto pending = transport::prepare(test::offer_of(publisher), every, std::move(o));
    wire::Request r;
    REQUIRE(wire::parse(pending.open_message(), r) == wire::Ok);
    auto reply = transport::handle(publisher, pending.open_message());
    return {std::move(pending).start(reply, test::deadline(), test::closer_for(publisher)),
            r.open->ring_bytes};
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
// A subscription to an opaque stream whose publisher is a RawPeer, which sends frames by hand.
struct FakePublisher
{
    test::RawPeer peer;
    Subscription sub;
    std::uint64_t ring = 0;
    FakePublisher()
    {
        auto pending = transport::prepare({test::opaque_description(), test::small_limits(), 7},
                                          true, test::small_options());
        wire::Request r;
        REQUIRE(wire::parse(pending.open_message(), r) == wire::Ok);
        ring = r.open->ring_bytes;
        auto reply = peer.accept(pending.open_message());
        sub = std::move(pending).start(reply, test::deadline(), {});
    }
    // The frame its sequence makes, with the position in the packed ring that its header states.
    void frame(std::uint64_t sequence, std::size_t bytes, std::uint64_t position,
               bool packed = true)
    {
        wire::FrameMessage f{peer.session, sequence, bytes, sequence, 1};
        f.record_bytes = 8;
        f.packed = packed;
        f.position = position;
        std::array<std::byte, 56> header;
        std::vector<std::byte> payload(bytes);
        for(std::size_t i = 0; i < bytes; ++i)
            payload[i] = test::opaque_byte(sequence, i);
        peer.send(wire::Frame, {header.data(), wire::encode_into(header, f)}, payload);
    }
    std::string failure()
    {
        while(sub.read(test::deadline())) // what landed before the bad frame is still delivered
        {
        }
        CHECK(sub.outcome() == Outcome::Failed);
        return sub.health().failure;
    }
};
} // namespace

TEST_CASE("opaque frames of 1 byte, an eager size, a rendezvous size and the maximum keep every "
          "byte and their records")
{
    Publisher publisher(test::opaque_description(k_max), limits(2));
    auto every = test::subscribe(publisher, true, options());
    auto fast = options();
    fast.max_rate = 1e6; // faster than a latest session's default on a log
    auto latest = test::subscribe(publisher, false, fast);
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
    auto sub = test::subscribe(publisher, true, options());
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

TEST_CASE("finish wakes every claim that waits for room with no deadline, the first and those "
          "queued behind it")
{
    Publisher publisher(test::opaque_description(k_max), limits());
    publisher.ucx_start();
    auto held = hold_all(publisher, k_max / 4);
    REQUIRE_FALSE(held.empty());
    Waiter first(publisher, k_max);
    REQUIRE(first.waits());
    Waiter second(publisher, k_max / 4);
    REQUIRE(second.waits());
    publisher.finish();
    CHECK(first.returned_empty());
    CHECK(second.returned_empty());
}

TEST_CASE("begin wakes a claim that waits for room with no deadline, and the next instance grants")
{
    Publisher publisher(test::opaque_description(k_max), limits());
    publisher.ucx_start();
    auto held = hold_all(publisher, k_max / 4);
    REQUIRE_FALSE(held.empty());
    Waiter claim(publisher, k_max);
    REQUIRE(claim.waits());
    std::jthread next([&] { publisher.begin(test::opaque_description(k_max)); });
    CHECK(claim.returned_empty());
    held.clear(); // the old instance ends once its slots are back
    next.join();
    publisher.ucx_start();
    CHECK(publisher.acquire(soon(), k_max));
}

TEST_CASE("finish wakes an acquire that waits for a free slot with no deadline")
{
    Publisher publisher(test::small_description(), limits());
    publisher.ucx_start();
    auto held = hold_all(publisher, std::nullopt);
    REQUIRE_FALSE(held.empty());
    Waiter acquire(publisher, std::nullopt);
    REQUIRE(acquire.waits());
    publisher.finish();
    CHECK(acquire.returned_empty());
}

TEST_CASE("an every session that the next frame waits for at routing is evicted after "
          "pressure_timeout once the source is full, and the device goes on")
{
    auto l = limits();
    l.pressure_timeout = 300ms;
    Publisher publisher(test::opaque_description(), l);
    auto [sub, ring] = open(publisher, true, options(2ull << 20));
    REQUIRE(test::publish_opaque(publisher, 1000, 0));
    auto held = sub.read(test::deadline()); // it pins the subscriber's ring
    REQUIRE(held);
    const std::uint64_t sent = 2 * (ring + (16ull << 20)) / (64 << 10); // more than both hold
    for(std::uint64_t i = 1; i < sent; ++i)
        REQUIRE(test::publish_opaque(publisher, 64 << 10, i));
    CHECK(test::eventually([&] { return publisher.health().failed_every == 1; }));
    CHECK_FALSE(publisher.health().pressure);
    held.reset();
    while(sub.read(test::deadline())) // what landed before End is still delivered
    {
    }
    CHECK(sub.outcome() == Outcome::Failed);
    CHECK(sub.health().failure.starts_with("evicted"));
}

TEST_CASE("a lent ring's opaque slot has the size acquired, and sends that much of the device's "
          "buffer")
{
    auto l = limits();
    l.lend_source = true;
    Publisher publisher(test::opaque_description(), l);
    auto ring = publisher.lent_ring();
    REQUIRE(ring.size() >= 2 * (64 << 10));
    auto sub = test::subscribe(publisher, true, options());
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

TEST_CASE("an array batch gives each frame's bytes too")
{
    Publisher publisher(test::small_description(), test::small_limits(1));
    auto sub = test::subscribe(publisher, true, {.budget = 4ull << 20, .batch = 2, .max_wait = 1s});
    test::publish_one(publisher, std::byte{1});
    test::publish_one(publisher, std::byte{2});
    auto batch = sub.read(test::deadline());
    REQUIRE(batch);
    REQUIRE(batch->frames() == 2);
    CHECK(batch->payload(1).data() == static_cast<const std::byte *>(batch->payload()) + 128);
    CHECK((batch->payload(1).size() == 128 && batch->payload(1)[127] == std::byte{2}));
}

// UCX does not promise that headers arrive in the order sent. With two eager rails it delivers a
// small frame while an earlier one is still in fragments, and a subscriber that placed frames by
// their order of arrival failed within some tens of frames. A host with one network device runs
// one rail both times.
TEST_CASE("frames of every size sent at once arrive whole and in sequence, each with its record, "
          "on one eager rail and on two")
{
    auto rails = GENERATE(as<std::string>{}, "1", "2");
    ::setenv("TANGO_UCX_UCX_TLS", "tcp", 1);
    ::setenv("TANGO_UCX_UCX_MAX_EAGER_RAILS", rails.c_str(), 1);
    Publisher publisher(test::opaque_description(k_max), limits());
    auto sub = test::subscribe(publisher, true, options(32ull << 20));
    ::unsetenv("TANGO_UCX_UCX_TLS");
    ::unsetenv("TANGO_UCX_UCX_MAX_EAGER_RAILS");
    // One eager packet, eager fragments and rendezvous, in no order; the frame starts with
    // its seed.
    auto bytes = [](std::uint64_t i)
    {
        const std::size_t most[] = {512, 512, 512, 16'000, 16'000, 200'000, 200'000, k_max};
        auto h = (i + 1) * 0x9e3779b97f4a7c15ull;
        return 8 + std::size_t(h >> 20 & 0xfffff) % (most[h >> 61] - 7);
    };
    const std::uint64_t frames = 4000;
    publisher.ucx_start();
    std::jthread device(
        [&]
        {
            for(std::uint64_t i = 0; i < frames; ++i)
            {
                auto slot = publisher.acquire(test::deadline(), bytes(i));
                if(!slot)
                    break;
                std::memcpy(slot->payload().data(), &i, sizeof(i));
                std::memcpy(slot->fields().data(), &i, sizeof(i));
                std::move(*slot).publish_bytes(bytes(i), i);
            }
            publisher.finish();
        });
    std::uint64_t next = 0;
    for(auto batch = sub.read(test::deadline()); batch; batch = sub.read(test::deadline()), ++next)
    {
        auto frame = batch->payload(0);
        auto *record = static_cast<const std::byte *>(batch->records());
        REQUIRE((batch->index(0) == next && frame.size() == bytes(next)));
        REQUIRE((wire::get64(frame.data()) == next && wire::get64(record + 16) == next));
    }
    INFO(rails << " eager rails over " << sub.health().transport << ": " << sub.health().failure);
    CHECK(next == frames);
    CHECK(sub.outcome() == Outcome::End);
}

TEST_CASE("a packed ring takes frames whose headers arrive out of sequence, each where its "
          "publisher states")
{
    FakePublisher fake;
    const std::size_t bytes[] = {100, 2000, 7, 300}; // one directly after the other
    const std::uint64_t at[] = {0, 100, 2100, 2107};
    for(auto q : {2, 0, 3, 1})
        fake.frame(q, bytes[q], at[q]);
    const std::byte *first = nullptr;
    for(std::uint64_t q = 0; q < 4; ++q)
    {
        auto batch = fake.sub.read(test::deadline());
        REQUIRE(batch);
        REQUIRE(batch->index(0) == q); // delivered in sequence
        auto frame = batch->payload(0);
        first = q ? first : frame.data();
        bool same = frame.size() == bytes[q] && frame.data() == first + at[q];
        for(std::size_t i = 0; same && i < frame.size(); ++i)
            same = frame[i] == test::opaque_byte(q, i);
        CHECK(same);
    }
    CHECK_FALSE(fake.sub.outcome());
}

TEST_CASE("grants within a packed ring's room always fit, whatever the lengths and the releases")
{
    using transport::place;
    std::mt19937_64 random(7);
    for(auto [ring, max] : {std::pair{100ull, 30ull}, {64, 32}, {59, 29}, {1000, 7}, {4096, 1365}})
    {
        struct Live
        {
            std::uint64_t at, bytes;
        };
        std::deque<Live> live; // sent and not credited, oldest first
        std::uint64_t sent = 0, credited = 0, grants = 0, wraps = 0, frames = 0;
        for(int step = 0; step < 50'000; ++step)
            switch(random() % 3)
            {
                case 0: // the publisher grants a slot while there is room
                    grants += transport::ring_room(sent - credited, grants, max, ring);
                    break;
                case 1: // the device publishes a granted slot, with any length
                {
                    if(!grants)
                        break;
                    auto bytes = random() % 4 ? 1 + random() % max : max;
                    auto at = place(sent, bytes, ring);
                    REQUIRE(at % ring + bytes <= ring);     // it does not straddle the end
                    REQUIRE(at + bytes - credited <= ring); // what the subscriber checks
                    for(const auto &l : live)               // and it is on no frame still held
                        REQUIRE((at % ring + bytes <= l.at % ring ||
                                 l.at % ring + l.bytes <= at % ring));
                    wraps += at != sent;
                    live.push_back({at, bytes});
                    sent = at + bytes;
                    --grants;
                    ++frames;
                    break;
                }
                default: // the subscriber credits its oldest frame
                    if(!live.empty())
                    {
                        credited = live.front().at + live.front().bytes;
                        live.pop_front();
                    }
            }
        INFO("ring " << ring << ", max " << max << ": " << frames << " frames, " << wraps
                     << " wraps");
        CHECK((frames > 5'000 && wraps > 50));
        CHECK(transport::ring_room(0, 0, max, ring)); // an empty ring always grants
    }
}

TEST_CASE("a held batch keeps its bytes while frames of other lengths fill the packed ring, and "
          "the device waits until it is released")
{
    Publisher publisher(test::opaque_description(), limits());
    auto [sub, ring] = open(publisher, true, options(2ull << 20));
    REQUIRE(test::publish_opaque(publisher, 50'000, 0));
    auto held = sub.read(test::deadline());
    REQUIRE(held);
    std::uint64_t sent = 1;
    while(test::publish_opaque(publisher, length(sent), sent, soon()))
        ++sent;
    // The frames that do not fit the ring wait in the source log, and the device waits once they
    // fill it.
    Health h;
    CHECK(test::eventually([&] { return (h = publisher.health()).pressure; }));
    CHECK(h.pressure_from == 1);
    CHECK(test::first_row(publisher, "room") == 0);
    auto brief = [] { return Deadline::clock::now() + 100ms; };
    std::uint64_t arrived = 1, bytes = 50'000;
    while(auto batch = sub.read(brief()))
    {
        CHECK(test::is_opaque_frame(*batch, 0, length(arrived), arrived));
        bytes += length(arrived++);
    }
    // The ring is full to within the next frame and its wrap, and every later batch is released
    // but nothing is credited past the held one.
    CHECK(arrived < sent);
    CHECK((bytes > ring - 2 * (64 << 10) && bytes <= ring));
    CHECK_FALSE(test::publish_opaque(publisher, 1, sent, brief()));
    CHECK(test::is_opaque_frame(*held, 0, 50'000, 0));
    held.reset();
    for(; arrived < sent; ++arrived)
    {
        auto batch = sub.read(test::deadline());
        REQUIRE(batch);
        REQUIRE(test::is_opaque_frame(*batch, 0, length(arrived), arrived));
    }
    for(auto end = sent + 8 * ring / (64 << 10); sent < end; ++sent) // about four laps
    {
        REQUIRE(test::publish_opaque(publisher, length(sent), sent));
        auto batch = sub.read(test::deadline());
        REQUIRE(batch);
        REQUIRE(test::is_opaque_frame(*batch, 0, length(sent), sent));
    }
    REQUIRE(test::publish_opaque(publisher, 12'345, sent));
    held = sub.read(test::deadline());
    REQUIRE(held);
    sub.close(test::deadline());
    CHECK(test::is_opaque_frame(*held, 0, 12'345, sent)); // a held batch outlives the close
}

TEST_CASE("a latest subscription to an opaque stream skips what its packed ring has no room for")
{
    Publisher publisher(test::opaque_description(), limits());
    auto [sub, ring] = open(publisher, false, options(2ull << 20));
    REQUIRE(test::publish_opaque(publisher, 40'000, 0));
    auto held = sub.read(test::deadline());
    REQUIRE(held);
    std::uint64_t sent = 1;
    for(auto end = 4 * ring / (64 << 10); sent < end; ++sent) // two rings' worth: never a wait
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

TEST_CASE("a latest session whose send never completes holds a copy, not the source log: the "
          "device and an every subscriber go on, and later frames skip it")
{
    Publisher publisher(test::opaque_description(k_max), limits(2));
    auto every = test::subscribe(publisher, true, options());
    test::RawPeer viewer; // a viewer on a slow link: it stops progressing once it is Ready
    REQUIRE(viewer.open(publisher, false, 4, 4 * k_max) == wire::Ok);
    REQUIRE(viewer.progress_until([&] { return viewer.count(wire::Ready) == 1; }));
    const std::uint64_t frames = 4 * (16ull << 20) / (k_max / 2); // about four laps of the log
    for(std::uint64_t i = 0; i < frames; ++i)
    {
        // A rendezvous size, so the send to the viewer waits for it.
        REQUIRE(test::publish_opaque(publisher, k_max / 2, i, soon(), true));
        auto batch = every.read(test::deadline());
        REQUIRE(batch);
        REQUIRE(test::is_opaque_frame(*batch, 0, k_max / 2, i));
    }
    CHECK(publisher.health().skipped >= frames - 2);
    CHECK_FALSE(publisher.health().pressure);
}

TEST_CASE("an opaque batch the packed ring cannot hold is cut when the ring is full, and its "
          "subscription is not evicted")
{
    auto l = limits();
    l.pressure_timeout = 300ms;
    Publisher publisher(test::opaque_description(), l);
    auto o = options(2ull << 20, 64); // the ring holds fewer than 32 frames of the maximum
    o.max_wait = 30s;
    auto sub = test::subscribe(publisher, true, o);
    const std::uint64_t frames = 100;
    std::jthread device(
        [&]
        {
            for(std::uint64_t i = 0; i < frames; ++i)
                if(!test::publish_opaque(publisher, 64 << 10, i))
                    break;
            publisher.finish();
        });
    std::uint64_t next = 0;
    while(auto batch = sub.read(test::deadline()))
    {
        CHECK(batch->frames() < 32);
        next += batch->frames();
    }
    CHECK(next == frames);
    CHECK(sub.outcome() == Outcome::End);
    CHECK(publisher.health().failed_every == 0);
}

TEST_CASE("after finish, an every session that frames wait for is not evicted, and gets them all")
{
    auto l = limits();
    l.pressure_timeout = 300ms;
    Publisher publisher(test::opaque_description(), l);
    auto [sub, ring] = open(publisher, true, options(2ull << 20));
    const std::uint64_t sent = 120; // more than the ring holds, less than the source
    for(std::uint64_t i = 0; i < sent; ++i)
        REQUIRE(test::publish_opaque(publisher, length(i), i));
    REQUIRE(test::eventually([&] { return test::first_row(publisher, "room") == 0; }));
    publisher.finish();
    std::this_thread::sleep_for(1s); // past the pressure timeout
    CHECK_FALSE(publisher.health().pressure);
    for(std::uint64_t i = 0; i < sent; ++i)
    {
        auto batch = sub.read(test::deadline());
        INFO("frame " << i << ", failure: " << sub.health().failure);
        REQUIRE(batch);
        REQUIRE(test::is_opaque_frame(*batch, 0, length(i), i));
    }
    CHECK_FALSE(sub.read(test::deadline()));
    CHECK(sub.outcome() == Outcome::End);
    CHECK(publisher.health().failed_every == 0);
}

TEST_CASE("an opaque batch is one run of bytes, cut where the packed ring wraps, and End follows "
          "the last")
{
    Publisher publisher(test::opaque_description(), limits());
    auto o = options(2ull << 20, 4);
    o.max_wait = 1s;
    auto [sub, ring] = open(publisher, true, o);
    const std::uint64_t frames = 3 * ring / 30'000; // about three laps
    auto bytes = [](std::uint64_t i) { return std::size_t(21'000 + i % 7 * 3'000); };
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
        REQUIRE(batch->frames() <= 4);
        for(std::size_t i = 0; i < batch->frames(); ++i, ++next)
        {
            REQUIRE(batch->index(i) == next);
            REQUIRE(test::is_opaque_frame(*batch, i, bytes(next), next));
            if(i) // each frame starts where the one before it ends
                REQUIRE(batch->payload(i).data() == batch->payload(i - 1).data() + bytes(next - 1));
        }
        wraps += batch->payload(0).data() < before;
        before = batch->payload(0).data();
        if(batch->frames() == 4 && !copy)
            copy = batch->copy();
    }
    CHECK(next == frames);
    CHECK((wraps == 2 || wraps == 3));
    CHECK(sub.outcome() == Outcome::End);
    REQUIRE(copy); // a copy is one run too, and held no ring bytes while the rest arrived
    for(std::size_t i = 0; i < 4; ++i)
        CHECK(test::is_opaque_frame(*copy, i, bytes(copy->index(i)), copy->index(i)));
    CHECK(copy->payload(3).data() == copy->payload(0).data() + bytes(copy->index(0)) +
                                         bytes(copy->index(1)) + bytes(copy->index(2)));
}

TEST_CASE("a publisher that sends more bytes than were credited, a frame placed on another or "
          "across the ring's end, or one of no length or over the maximum, fails the subscription")
{
    const std::size_t max = 64 << 10;
    SECTION("more bytes than the ring has")
    {
        FakePublisher fake;
        auto fit = fake.ring / max;
        for(std::uint64_t q = 0; q <= fit; ++q)
            fake.frame(q, max, q * max);
        std::vector<Batch> held; // nothing is released, so nothing is credited
        for(std::uint64_t q = 0; q < fit; ++q)
        {
            auto batch = fake.sub.read(test::deadline());
            REQUIRE(batch);
            CHECK(batch->payload(0).size() == max);
            held.push_back(std::move(*batch));
        }
        CHECK(fake.failure().find("invalid frame") != std::string::npos);
    }
    SECTION("across the ring's end, within the bytes Credit returned")
    {
        FakePublisher fake;
        fake.frame(0, 100, 0);
        REQUIRE(fake.sub.read(test::deadline())); // released at once, and credited
        REQUIRE(test::eventually([&] { return fake.sub.health().slots_held == 0; }));
        fake.frame(2, 100, fake.ring - 50);
        CHECK(fake.failure().find("invalid frame") != std::string::npos);
    }
    struct Sent
    {
        std::uint64_t sequence;
        std::size_t bytes;
        std::uint64_t at;
        bool packed = true;
    };
    for(const auto &[name, sent] :
        std::initializer_list<std::pair<const char *, std::vector<Sent>>>{
            {"no byte left for the frame before it", {{1, 100, 0}}},
            {"on the frame before it", {{0, 1000, 0}, {1, 100, 500}}},
            {"not directly after the frame before it", {{0, 1000, 0}, {1, 100, 1001}}},
            {"no byte left before a later frame that arrived first",
             {{2, 100, 1000}, {0, 1000, 0}}},
            {"on a later frame that arrived first", {{1, 100, 1000}, {0, 1001, 0}}},
            {"over the maximum", {{0, max + 1, 0}}},
            {"no bytes", {{0, 0, 0}}},
            {"an array stream's header, with no position", {{0, 100, 0, false}}}})
        SECTION(name)
        {
            FakePublisher fake;
            for(const auto &f : sent)
                fake.frame(f.sequence, f.bytes, f.at, f.packed);
            CHECK(fake.failure().find("invalid frame") != std::string::npos);
        }
}

TEST_CASE("an Open without a packed ring is refused, and a Credit for more bytes than were sent "
          "ends the session with End(protocol)")
{
    Publisher publisher(test::opaque_description(), limits(2));
    test::RawPeer none, peer;
    CHECK(none.open(publisher, true, 4) == wire::Malformed);
    CHECK(none.open(publisher, true, 4, 2 * (64 << 10) - 1) == wire::Malformed);
    peer.session += 1;
    REQUIRE(peer.open(publisher, true, 4, 1 << 20) == wire::Ok);
    REQUIRE(test::publish_opaque(publisher, 100, 0));
    REQUIRE(peer.progress_until([&] { return peer.count(wire::Frame) == 1; }));
    auto credit = wire::encode(wire::CreditMessage{peer.session, 1, 100});
    peer.send(wire::Credit, credit); // what was sent: the ring is empty again
    REQUIRE(test::publish_opaque(publisher, 200, 1));
    REQUIRE(peer.progress_until([&] { return peer.count(wire::Frame) == 2; }));
    wire::FrameMessage second; // the publisher states where it placed the frame
    REQUIRE(wire::decode(peer.got.back().second, 8, true, second));
    CHECK((second.packed && second.sequence == 1 && second.position == 100));
    CHECK(peer.count(wire::End) == 0);
    credit = wire::encode(wire::CreditMessage{peer.session, 2, 301});
    peer.send(wire::Credit, credit);
    REQUIRE(peer.progress_until([&] { return peer.count(wire::End) == 1; }));
    wire::EndMessage end;
    REQUIRE(wire::decode(peer.got.back().second, end));
    CHECK(end.reason == wire::Protocol);
}

TEST_CASE("a 256 MiB packed ring holds several hundred frames of about 300 KiB under a 9 MiB "
          "maximum, and none is overwritten while its batch is held")
{
    const std::uint64_t max = 9ull << 20;
    auto l = limits();
    l.budget = 64ull << 20;
    Publisher publisher(test::opaque_description(max), l);
    auto [sub, ring] = open(publisher, true, options(256ull << 20));
    auto bytes = [](std::uint64_t i) { return std::size_t((280 << 10) + i % 41 * 1000); };
    std::vector<Batch> held;
    auto brief = [] { return Deadline::clock::now() + 100ms; };
    std::uint64_t published = 0;
    for(; test::publish_opaque(publisher, bytes(published), published, soon()); ++published)
        if(auto batch = sub.read(brief()))
            held.push_back(std::move(*batch));
    while(auto batch = sub.read(brief()))
        held.push_back(std::move(*batch));
    INFO("a ring of " << ring << " bytes held " << held.size() << " frames");
    CHECK(held.size() > 750);       // slots of the maximum would hold 28
    CHECK(published > held.size()); // the rest wait in the source slots
    CHECK(test::eventually([&] { return publisher.health().pressure; }));
    for(std::uint64_t i = 0; i < held.size(); ++i)
        REQUIRE(test::is_opaque_frame(held[i], 0, bytes(i), i));
}

TEST_CASE("an opaque stream's plans: a log and copies for latest sessions at the source, a packed "
          "ring to receive")
{
    using namespace TangoUcx::transport;
    auto d = test::opaque_description(9ull << 20);
    auto p = plan_publisher(d, {.budget = 64ull << 20, .max_sessions = 1}, 256, 4096);
    auto lent = plan_publisher(d, {.budget = 64ull << 20, .max_sessions = 1, .lend_source = true},
                               256, 4096);
    CHECK((p.sizes.opaque && p.sizes.frame_bytes == 9ull << 20));
    CHECK(lent.source_bytes == lent.slot_count * (9ull << 20)); // a lent ring keeps its buffers
    CHECK(p.copy_count == 2);
    CHECK(
        (p.source_bytes == p.log_bytes + 2 * (9ull << 20) && p.source_bytes >= lent.source_bytes));
    CHECK(p.slot_count == 1024); // records for frames much smaller than the maximum
    CHECK((p.charge <= 64ull << 20 && p.charge > (64ull << 20) - (1 << 20)));
    // Against fixed slots, which a lent ring keeps: as many frames of the maximum less the copies,
    // and no more bytes than the log's entries can fill, one frame skipped at the wrap included.
    for(std::uint64_t most : {64ull, 4096ull, 64ull << 10, 1ull << 20, 9ull << 20})
        for(std::uint64_t budget = 1 << 20; budget <= 2ull << 30; budget += budget / 7 + 4096)
            for(std::uint32_t sessions : {1u, 8u})
            {
                INFO("maximum " << most << ", budget " << budget << ", sessions " << sessions);
                auto od = test::opaque_description(most);
                PublisherLimits l{.budget = budget, .max_sessions = sessions};
                l.lend_source = true;
                std::optional<PublisherPlan> fixed;
                try
                {
                    fixed = plan_publisher(od, l, 256, 4096);
                }
                catch(const std::invalid_argument &)
                {
                }
                l.lend_source = false;
                if(!fixed || fixed->slot_count < sessions + 4)
                {
                    if(!fixed)
                        CHECK_THROWS_AS(plan_publisher(od, l, 256, 4096), std::invalid_argument);
                    continue; // a budget this small may have no room for the copies
                }
                auto log = plan_publisher(od, l, 256, 4096);
                CHECK(log.log_bytes / most >= fixed->slot_count - log.copy_count);
                CHECK(log.log_bytes <= (log.slot_count + 1ull) * most);
                CHECK(log.source_bytes == log.log_bytes + log.copy_count * most);
                CHECK(log.charge <= budget);
            }
    SubscriptionOptions o;
    o.batch = 100;
    auto s = plan_subscription({d, limits(), 1}, true, o, 256);
    CHECK((s.charge <= o.budget && s.charge > o.budget - (1 << 20)));
    CHECK(s.payload_bytes > 250ull << 20); // the tables take little of 256 MiB
    CHECK(
        (s.ring_depth % 100 == 0 && s.ring_depth >= 256 * (s.payload_bytes / (9ull << 20)) - 100));
    o.budget = 4ull << 20; // small frames: the tables take an eighth at most
    s = plan_subscription({test::opaque_description(64), limits(), 1}, true, o, 256);
    CHECK((s.charge <= o.budget && s.payload_bytes > 7 * (o.budget / 8) - (128 << 10)));
    o.budget = 27ull << 20;
    CHECK_THROWS_WITH(plan_subscription({d, limits(), 1}, true, o, 256),
                      Catch::Matchers::ContainsSubstring("needs three frames of 9437184 bytes"));
    d.shape = {4};
    CHECK_THROWS_WITH(sizes_of(d), Catch::Matchers::ContainsSubstring("has no shape"));
    CHECK_THROWS_WITH(sizes_of(test::opaque_description((1ull << 31) + 1)),
                      Catch::Matchers::ContainsSubstring("over 2 GiB"));
}

TEST_CASE("slots the device holds take no room in a packed ring until they are published")
{
    constexpr std::uint64_t held = 16, bytes = 1000;
    Publisher publisher(test::opaque_description(), limits());
    auto [sub, ring] = open(publisher, true, options(512 << 10));
    REQUIRE(ring < held * (64 << 10)); // the maximum for each would not fit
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
    { return wire::get64(static_cast<const std::byte *>(batch.records()) + i * 24 + 8); };
    auto intact = [&](const Batch &batch)
    {
        for(std::size_t i = 0; i < batch.frames(); ++i)
            if(!test::is_opaque_frame(batch, i, length_of(seed_of(batch, i)), seed_of(batch, i)))
                return false;
        return true;
    };
    auto brief = [] { return Deadline::clock::now() + 50ms; };
    Publisher publisher(test::opaque_description(), limits(2));
    auto [every, ring] = open(publisher, true, options(384 << 10, 4));
    auto latest = test::subscribe(publisher, false, options(1 << 20));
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
            if(!held.empty())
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
