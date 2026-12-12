// SPDX-FileCopyrightText: 2026 Copyright contributors to the tango-ucx project
// SPDX-License-Identifier: LGPL-3.0-or-later
#include "fixtures/pair.h"
#include <catch2/catch_test_macros.hpp>
#include <catch2/generators/catch_generators.hpp>
#include <tango-ucx/testing.h>

#include <nlohmann/json.hpp>

#include <atomic>
#include <cstring>
#include <thread>

using namespace TangoUcx;
using namespace std::chrono_literals;

namespace
{
constexpr auto k_quiet = 200ms; // the bound of a check that nothing happens
Deadline quiet()
{
    return std::chrono::steady_clock::now() + k_quiet;
}
Subscription join(Publisher &publisher, Delivery delivery,
                  SubscriptionOptions options = test::small_options())
{
    options.delivery = delivery;
    return testing::subscribe(publisher, std::move(options));
}
std::string status(Publisher &publisher, const nlohmann::json &document)
{
    auto text = document.is_string() ? document.get<std::string>() : document.dump();
    return nlohmann::json::parse(testing::command(publisher, text)).at("status");
}
// An array stream of small frames, or an opaque stream of frames up to 64 KiB.
struct Stream
{
    bool opaque;
    std::uint64_t frames = 0;
    // A ring of a few dozen frames for either.
    SubscriptionOptions ring() const
    {
        return {.budget = opaque ? 2ull << 20 : 128ull << 10};
    }
    Description description() const
    {
        return opaque ? test::opaque_description() : test::small_description();
    }
    // A frame published within `by`; false when no slot was granted.
    bool publish(Publisher &publisher, Deadline by = test::deadline())
    {
        bool done =
            opaque ? test::publish_opaque(publisher, 1 + frames * 7919 % (64 << 10), frames, by)
                   : publish_array(publisher, by);
        frames += done;
        return done;
    }
    static bool publish_array(Publisher &publisher, Deadline by)
    {
        publisher.ucx_start();
        auto slot = publisher.acquire(by);
        if(slot)
            std::move(*slot).publish();
        return slot.has_value();
    }
};
} // namespace

TEST_CASE("every and latest subscriptions observe the same published frame")
{
    Publisher publisher(test::small_description(), test::small_limits());
    auto every = join(publisher, Delivery::Every);
    auto latest = join(publisher, Delivery::Latest);
    test::publish_one(publisher, std::byte{0x3c}, 1234);
    auto eb = every.read(test::deadline());
    auto lb = latest.read(test::deadline());
    REQUIRE(eb);
    REQUIRE(lb);
    REQUIRE(eb->frames() == 1);
    REQUIRE(lb->frames() == 1);
    CHECK(eb->index(0) == lb->index(0));
    CHECK(eb->index(0) == 0);
    CHECK((eb->payload(0).size() == 128 &&
           eb->payload(0).data() == eb->payload())); // each frame's bytes too
    CHECK(static_cast<const std::byte *>(eb->payload())[0] == std::byte{0x3c});
    CHECK(static_cast<const std::byte *>(lb->payload())[0] == std::byte{0x3c});
    every.close(test::deadline());
    latest.close(test::deadline());
    publisher.finish();
}

TEST_CASE("a subscription's description has the publisher's application text")
{
    auto description = test::small_description();
    description.application_text = "scan_{index:04d}.h5";
    Publisher publisher(description, test::small_limits());
    auto subscription = join(publisher, Delivery::Latest);
    CHECK(subscription.description().application_text == "scan_{index:04d}.h5");
    subscription.close(test::deadline());
    publisher.finish();
}

// The UCX commands, in literal JSON: what each malformed or refused one is answered.
TEST_CASE("a refused UCX command gets a status, not an exception")
{
    auto limits = test::small_limits(1);
    limits.allow_every = false;
    Publisher publisher(test::small_description(), limits);
    auto pending =
        testing::prepare(testing::ucx_stream(publisher), test::small_options(Delivery::Latest));
    auto open = nlohmann::json::parse(pending.open_message());
    auto version = open.at("interface").get<std::string>();
    version = version.substr(version.find('/'));
    auto changed = [&](auto change)
    {
        auto m = open;
        change(m);
        return status(publisher, m);
    };
    auto session = [](std::uint64_t offset)
    {
        return [offset](auto &m)
        { m["session"] = m["session"].template get<std::uint64_t>() + offset; };
    };
    CHECK(status(publisher, "not json") == "malformed");
    CHECK(status(publisher, {{"interface", "tango-ucx-close/4.0"}, {"session", 1}}) == "version");
    CHECK(status(publisher, {{"interface", "tango-ucx-close" + version}, {"session", 99}}) ==
          "unknown-session");
    CHECK(changed([](auto &m) { m["delivery"] = "every"; }) == "every-refused");
    CHECK(changed([](auto &m)
                  { m["instance_id"] = m["instance_id"].template get<std::uint64_t>() + 1; }) ==
          "instance_id");
    auto accepted = testing::command(publisher, open.dump());
    REQUIRE(nlohmann::json::parse(accepted).at("status") == "ok");
    CHECK(status(publisher, open) == "malformed"); // a session id that a row holds
    CHECK(changed(session(1)) == "no-session");    // one row
    // The refusals left the accepted session as it was.
    auto sub = std::move(pending).start(accepted, test::deadline());
    test::publish_one(publisher);
    CHECK(sub.read(test::deadline()));
    publisher.finish();
    CHECK(changed(session(2)) == "finished");
}

TEST_CASE("a pull Open joins a started set, and is refused after the start without one, where "
          "every is refused, and with a range that is not whole batches, exceeds its ring or "
          "differs from the set's")
{
    constexpr std::uint32_t batch = 4, range = 8;
    auto options = test::small_options(Delivery::Pull, range);
    options.batch = batch;
    Publisher publisher(test::small_description(), test::small_limits(3));
    auto pending = testing::prepare(testing::ucx_stream(publisher), options);
    auto open = nlohmann::json::parse(pending.open_message());
    auto changed = [&](Publisher &to, auto change)
    {
        auto m = open;
        m["instance_id"] = nlohmann::json::parse(testing::ucx_stream(to)).at("instance_id");
        change(m);
        return status(to, m);
    };
    auto session = [](auto &m, std::uint64_t offset)
    { m["session"] = m["session"].template get<std::uint64_t>() + offset; };
    CHECK(changed(publisher, [&](auto &m) { m["range"] = range + 1; }) == "range");
    CHECK(changed(publisher, [&](auto &m)
                  { m["range"] = m["depth"].template get<std::uint32_t>() + batch; }) == "range");
    CHECK(changed(publisher, [](auto &) {}) == "ok"); // the set's first: its range is the set's
    CHECK(changed(publisher,
                  [&](auto &m)
                  {
                      session(m, 1);
                      m["range"] = 2 * range;
                  }) == "range");
    CHECK(changed(publisher, [&](auto &m) { session(m, 1); }) == "ok");
    publisher.ucx_start();
    CHECK(changed(publisher,
                  [&](auto &m)
                  {
                      session(m, 2);
                      m["range"] = 2 * range;
                  }) == "range");
    CHECK(changed(publisher, [&](auto &m) { session(m, 2); }) == "ok"); // a late puller
    Publisher alone(test::small_description(), test::small_limits(1));
    alone.ucx_start();
    CHECK(changed(alone, [](auto &) {}) == "started"); // no set was there at the start
    auto limits = test::small_limits(1);
    limits.allow_every = false;
    Publisher refusing(test::small_description(), limits);
    CHECK(changed(refusing, [](auto &) {}) == "every-refused");
    CHECK_THROWS(testing::prepare(testing::ucx_stream(refusing), options));
}

TEST_CASE("no slot is granted before ucx_start, and no every Open is accepted after it")
{
    Publisher publisher(test::small_description(), test::small_limits(3));
    auto archiver = join(publisher, Delivery::Every);
    CHECK_FALSE(publisher.acquire(quiet()));
    CHECK(publisher.health().slots_held == 0);
    CHECK_FALSE(publisher.health().started); // why the device got no slot
    publisher.ucx_start();
    CHECK(publisher.health().started);
    CHECK_THROWS(join(publisher, Delivery::Every));
    auto preview = join(publisher, Delivery::Latest); // latest joins a started publisher
    for(int i = 0; i < 3; ++i)
        test::publish_one(publisher);
    for(std::uint64_t i = 0; i < 3; ++i)
    {
        auto batch = archiver.read(test::deadline());
        REQUIRE(batch);
        CHECK(batch->index(0) == i); // from the first frame, with no grant ahead of its Open
    }
    CHECK(preview.read(test::deadline()));
    archiver.close(test::deadline());
    preview.close(test::deadline());
}

TEST_CASE("a fenced ucx_start waits for its every sessions, then every frame reaches them")
{
    Publisher publisher(test::small_description(), test::small_limits(3));
    std::atomic<bool> returned{false};
    bool started = false;
    std::thread device(
        [&]
        {
            started = publisher.ucx_start(2, test::deadline());
            returned = true;
        });
    auto archiver = join(publisher, Delivery::Every);
    auto preview = join(publisher, Delivery::Latest); // latest is not counted
    std::this_thread::sleep_for(50ms);
    CHECK_FALSE(returned);
    auto second = join(publisher, Delivery::Every);
    device.join();
    CHECK(started);
    CHECK(publisher.health().started);
    test::publish_one(publisher);
    for(auto *sub : {&archiver, &second})
    {
        auto batch = sub->read(test::deadline());
        REQUIRE(batch);
        CHECK(batch->index(0) == 0);
    }
    archiver.close(test::deadline());
    second.close(test::deadline());
    preview.close(test::deadline());
}

TEST_CASE("a fenced ucx_start gives up at its deadline without starting")
{
    Publisher publisher(test::small_description(), test::small_limits(3));
    auto archiver = join(publisher, Delivery::Every);
    auto begun = std::chrono::steady_clock::now();
    CHECK_FALSE(publisher.ucx_start(2, begun + 200ms));
    CHECK(std::chrono::steady_clock::now() - begun >= 200ms);
    CHECK_FALSE(publisher.health().started);
    CHECK_FALSE(publisher.acquire(test::deadline(std::chrono::seconds(0))));
    CHECK(publisher.ucx_start(1, test::deadline())); // the device may lower its count
    CHECK(publisher.ucx_start(2, test::deadline())); // a started instance stays started
    archiver.close(test::deadline());
}

TEST_CASE("an instance finished before ucx_start is never started")
{
    Publisher publisher(test::small_description(), test::small_limits());
    publisher.finish();
    CHECK_FALSE(publisher.ucx_start(0, test::deadline())); // it finished first
    publisher.ucx_start();
    CHECK_FALSE(publisher.health().started);
    CHECK_FALSE(publisher.acquire(test::deadline(std::chrono::seconds(0))));
}

TEST_CASE("a lent ring sends the device's own buffer and hands it back once sent")
{
    auto limits = test::small_limits();
    limits.lend_source = true;
    Publisher publisher(test::small_description(), limits);
    constexpr std::size_t frame = 128;
    auto ring = publisher.lent_ring();
    REQUIRE(ring.size() >= 2 * frame);
    auto archiver = join(publisher, Delivery::Every);
    publisher.ucx_start();
    std::ranges::fill(ring.subspan(frame, frame), std::byte{0x5a});
    std::atomic<int> back{0};
    for(int i = 0; i < 2; ++i) // two frames from one buffer, as a device sends a blank frame
    {
        auto slot = publisher.acquire(test::deadline());
        REQUIRE(slot);
        slot->fields()[0] = std::byte(i);
        std::move(*slot).publish_from(1, [&] { ++back; });
    }
    for(std::uint64_t i = 0; i < 2; ++i)
    {
        auto batch = archiver.read(test::deadline());
        REQUIRE(batch);
        CHECK(batch->index(0) == i);
        CHECK(static_cast<const std::byte *>(batch->payload())[frame - 1] == std::byte{0x5a});
    }
    CHECK(test::eventually([&] { return back == 2; }));
    archiver.close(test::deadline());
}

TEST_CASE("a lent ring's slot has no memory, and its buffer comes back with no session")
{
    auto limits = test::small_limits();
    limits.lend_source = true;
    Publisher publisher(test::small_description(), limits);
    publisher.ucx_start();
    auto slot = publisher.acquire(test::deadline());
    REQUIRE(slot);
    CHECK_THROWS_AS(slot->payload(), std::logic_error);
    CHECK_THROWS_AS(std::move(*slot).publish(), std::logic_error); // the slot stays held
    std::atomic<int> back{0};
    std::move(*slot).publish_from(0, [&] { ++back; });
    CHECK(test::eventually([&] { return back == 1; }));

    Publisher owned(test::small_description(), test::small_limits());
    owned.ucx_start();
    CHECK(owned.lent_ring().empty());
    auto own = owned.acquire(test::deadline());
    REQUIRE(own);
    CHECK_THROWS_AS(std::move(*own).publish_from(0, {}), std::logic_error);
}

TEST_CASE("a lent ring is empty once its instance finishes, and the next begin lends another")
{
    auto limits = test::small_limits();
    limits.lend_source = true;
    Publisher publisher(test::small_description(), limits);
    CHECK_FALSE(publisher.lent_ring().empty());
    publisher.finish();
    CHECK(publisher.lent_ring().empty());
    publisher.begin(test::small_description(), test::deadline());
    CHECK_FALSE(publisher.lent_ring().empty());
}

TEST_CASE("an every Open that races ucx_start is refused, or gets every frame from the first")
{
    int joined = 0;
    for(int round = 0; round < 12; ++round)
    {
        Publisher publisher(test::small_description(), test::small_limits(1));
        auto pending = testing::prepare(testing::ucx_stream(publisher), test::small_options());
        std::jthread device( // starts and publishes at once, while the Open is on its way
            [&]
            {
                std::this_thread::sleep_for(std::chrono::microseconds(40 * round));
                for(int i = 0; i < 3; ++i)
                    test::publish_one(publisher);
            });
        auto reply = testing::command(publisher, pending.open_message());
        device.join();
        if(nlohmann::json::parse(reply).at("status") == "started")
            continue;
        auto sub = std::move(pending).start(reply, test::deadline());
        for(std::uint64_t i = 0; i < 3; ++i)
        {
            auto batch = sub.read(test::deadline());
            REQUIRE(batch);
            CHECK(batch->index(0) == i);
        }
        ++joined;
    }
    INFO("joined in " << joined << " of 12 rounds");
    SUCCEED();
}

TEST_CASE("an every session without room makes the device wait, and Health says so for as long")
{
    Publisher publisher(test::small_description(), test::small_limits(1)); // pressure_timeout 0
    auto sub = join(publisher, Delivery::Every, {.budget = 128ull << 10, .label = "slow"});
    Stream array{false};
    while(array.publish(publisher, quiet()))
    {
    }
    auto h = publisher.health();
    CHECK(test::eventually([&] { return (h = publisher.health()).pressure; }));
    CHECK(h.pressure_from != 0); // the session it waits for
    CHECK(h.slots_free > 0);     // the device waits for room, not for memory
    CHECK(h.failed_every == 0);
    CHECK(sub.read(test::deadline())); // one batch released: room for one more frame
    CHECK(publisher.acquire(test::deadline()));
    sub.close(test::deadline());
}

TEST_CASE("eviction ends a stalled every session with End(evicted), and latest is never evicted")
{
    Stream stream{GENERATE(false, true)};
    INFO((stream.opaque ? "opaque" : "array"));
    auto limits = test::small_limits(2);
    limits.budget = 16ull << 20;
    limits.pressure_timeout = 300ms;
    Publisher publisher(stream.description(), limits);
    auto stalled = join(publisher, Delivery::Every, stream.ring());
    auto idle = join(publisher, Delivery::Latest, stream.ring());
    // The stalled session reads nothing, so its ring fills and then the device waits for it.
    while(publisher.health().failed_every == 0 && stream.frames < 100'000)
        REQUIRE(stream.publish(publisher));
    CHECK(test::eventually([&] { return publisher.health().failed_every == 1; }));
    CHECK(stream.publish(publisher)); // the device goes on
    std::uint64_t delivered = 0;
    while(auto batch = stalled.read(test::deadline())) // what landed before End is delivered
        delivered += batch->frames();
    CHECK(delivered > 0);
    CHECK(stalled.outcome() == Outcome::Failed);
    CHECK(stalled.health().failure.starts_with("evicted"));
    CHECK(publisher.health().latest == 1);
    stalled.close(test::deadline());
    idle.close(test::deadline());
}

TEST_CASE("a latest session is paced by max_rate, and every frame it misses is a skip")
{
    Publisher publisher(test::small_description(), test::small_limits(1));
    auto sub = join(publisher, Delivery::Latest, {.budget = 1ull << 20, .max_rate = 10});
    std::uint64_t n = 0;
    auto start = std::chrono::steady_clock::now();
    for(; std::chrono::steady_clock::now() - start < 1s; ++n)
        test::publish_one(publisher);
    auto elapsed = std::chrono::steady_clock::now() - start;
    REQUIRE(
        test::eventually([&] { return sub.health().frames + publisher.health().skipped == n; }));
    auto received = sub.health().frames;
    INFO("published " << n << ", received " << received);
    CHECK(received >= 2);
    CHECK(received <= elapsed / 100ms + 1);
    sub.close(test::deadline());
}

TEST_CASE("after finish, an every session that frames wait for is not evicted, and gets them all")
{
    Stream stream{GENERATE(false, true)};
    INFO((stream.opaque ? "opaque" : "array"));
    auto limits = test::small_limits(1);
    limits.budget = 16ull << 20;
    limits.pressure_timeout = 300ms;
    Publisher publisher(stream.description(), limits);
    auto sub = join(publisher, Delivery::Every, stream.ring());
    // More than the session's ring holds and less than the source: frames wait for the session.
    while(stream.frames < 120 && stream.publish(publisher, quiet()))
    {
    }
    publisher.finish();
    std::this_thread::sleep_for(1s);          // past the pressure timeout
    CHECK_FALSE(publisher.health().pressure); // the device waits for no grant after finish
    for(std::uint64_t i = 0; i < stream.frames; ++i)
    {
        auto batch = sub.read(test::deadline());
        INFO("frame " << i << ", failure: " << sub.health().failure);
        REQUIRE(batch);
        CHECK(batch->index(0) == i);
    }
    CHECK_FALSE(sub.read(test::deadline()));
    CHECK(sub.outcome() == Outcome::End);
    CHECK(publisher.health().failed_every == 0);
    sub.close(test::deadline());
}

TEST_CASE("frames are routed in grant order, and a cancelled slot uses no frame index")
{
    Publisher publisher(test::small_description(), test::small_limits(1));
    auto sub = join(publisher, Delivery::Every);
    publisher.ucx_start();
    auto fill = [](Slot &s, int v) { std::memset(s.payload().data(), v, s.payload().size()); };
    auto a = publisher.acquire(test::deadline());
    auto b = publisher.acquire(test::deadline());
    auto c = publisher.acquire(test::deadline());
    REQUIRE((a && b && c));
    fill(*a, 0xa);
    fill(*b, 0xb);
    std::move(*b).publish();
    c.reset(); // cancelled
    CHECK_FALSE(sub.read(quiet()));
    std::move(*a).publish();
    test::publish_one(publisher, std::byte{0xd});
    for(int i : {0xa, 0xb, 0xd})
    {
        auto batch = sub.read(test::deadline());
        REQUIRE(batch);
        CHECK(static_cast<const std::uint8_t *>(batch->payload())[0] == i);
        CHECK(batch->index(0) == std::uint64_t(i == 0xa ? 0 : i == 0xb ? 1 : 2));
    }
    sub.close(test::deadline());
}

// Each frame is published after both loops have found no work for longer than they poll: it is
// posted to a publisher loop that waits, and reaches a subscription loop that waits. So does the
// release of its batch.
TEST_CASE("frames published while the loops wait all arrive, in order")
{
    Publisher publisher(test::small_description(), test::small_limits(1));
    auto sub = join(publisher, Delivery::Every);
    for(std::uint64_t i = 0; i < 50; ++i)
    {
        std::this_thread::sleep_for(2ms);
        test::publish_one(publisher);
        auto batch = sub.read(test::deadline());
        REQUIRE(batch);
        CHECK(batch->index(0) == i);
    }
    sub.close(test::deadline());
}
