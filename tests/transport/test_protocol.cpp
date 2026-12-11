// SPDX-FileCopyrightText: 2026 Copyright contributors to the tango-ucx project
// SPDX-License-Identifier: LGPL-3.0-or-later
//
// A fake peer that breaks the protocol, as no real one would: what a publisher and a
// subscription do with it.
#include "fixtures/raw_peer.h"
#include <catch2/catch_test_macros.hpp>
#include <tango-ucx/testing.h>

#include <cstring>
#include <thread>

using namespace TangoUcx;
using namespace std::chrono_literals;

namespace
{
Deadline in(std::chrono::milliseconds n = 5s)
{
    return std::chrono::steady_clock::now() + n;
}
PublisherLimits limits(std::uint32_t sessions = 1)
{
    return {.budget = 8ull << 20, .max_sessions = sessions, .allow_every = true};
}
Description description()
{
    return {Element::U8, {128}, 8, "u1"};
}
void publish_one(Publisher &publisher)
{
    publisher.ucx_start();
    auto slot = publisher.acquire(in());
    REQUIRE(slot);
    std::move(*slot).publish();
}
SubscriptionOptions options()
{
    return {.budget = 4ull << 20, .batch = 1, .max_wait = std::chrono::microseconds(100)};
}
// The Close documents a subscription sent for its sessions.
struct Closes
{
    std::vector<std::uint64_t> sessions;
    transport::Closer closer(Publisher *publisher = nullptr)
    {
        return [this, publisher](std::string_view doc, Deadline)
        {
            wire::Request r;
            if(wire::parse(doc, r) == wire::Ok && !r.open)
                sessions.push_back(r.close.session);
            wire::Reply reply;
            return publisher && wire::parse(transport::handle(*publisher, doc), reply) &&
                   reply.status == wire::Ok;
        };
    }
};
template <class Done> bool eventually(Done done)
{
    for(auto until = in(10s); !done(); std::this_thread::sleep_for(5ms))
        if(std::chrono::steady_clock::now() > until)
            return done();
    return true;
}
// A subscription whose publisher is a RawPeer, which sends Frame and End by hand.
struct FakePublisher
{
    test::RawPeer peer;
    Subscription sub;
    FakePublisher()
    {
        auto pending = transport::prepare({description(), limits(), 7}, true, options());
        auto reply = peer.accept(pending.open_message());
        sub = std::move(pending).start(reply, in(), {});
    }
    void frame(std::uint64_t sequence, std::uint64_t session_offset = 0)
    {
        wire::FrameMessage f{peer.session + session_offset, sequence, 128, sequence, 1};
        f.record_bytes = 8;
        std::array<std::byte, 48> header;
        std::array<std::byte, 128> payload{};
        wire::encode_into(header, f);
        peer.send(wire::Frame, header, payload);
    }
    void end(std::uint64_t sequences)
    {
        peer.send(wire::End, wire::encode(wire::EndMessage{peer.session, sequences, sequences}));
    }
};
} // namespace

TEST_CASE("a Credit above the frames sent ends the session with End(protocol)")
{
    Publisher publisher(description(), limits());
    test::RawPeer peer;
    REQUIRE(peer.open(publisher, true, 4) == wire::Ok);
    REQUIRE(peer.progress_until([&] { return peer.count(wire::Ready) == 1; }));
    peer.send(wire::Credit, wire::encode(wire::CreditMessage{peer.session, 1}));
    REQUIRE(peer.progress_until([&] { return peer.count(wire::End) == 1; }));
    wire::EndMessage end;
    REQUIRE(wire::decode(peer.got.back().second, end));
    CHECK(end.session == peer.session);
    CHECK(end.reason == wire::Protocol);
    CHECK(eventually([&] { return publisher.health().failed_every == 1; }));
}

TEST_CASE("a Credit below one already received is ignored")
{
    Publisher publisher(description(), limits());
    test::RawPeer peer;
    REQUIRE(peer.open(publisher, true, 4) == wire::Ok);
    publish_one(publisher);
    publish_one(publisher);
    REQUIRE(peer.progress_until([&] { return peer.count(wire::Frame) == 2; }));
    peer.send(wire::Credit, wire::encode(wire::CreditMessage{peer.session, 2}));
    peer.send(wire::Credit, wire::encode(wire::CreditMessage{peer.session, 1}));
    // Room stays at the depth: four more frames fit, where a credit of 1 would leave room for 3.
    for(int i = 0; i < 4; ++i)
        publish_one(publisher);
    CHECK(peer.progress_until([&] { return peer.count(wire::Frame) == 6; }));
    CHECK(peer.count(wire::End) == 0);
    CHECK(publisher.health().failed_every == 0);
}

// End is a bound: it does not complete before an earlier frame lands.
TEST_CASE("End that arrives before its frames still ends End")
{
    FakePublisher fake;
    fake.end(2);
    fake.frame(0);
    fake.frame(1);
    CHECK(fake.sub.read(in()));
    CHECK(fake.sub.read(in()));
    CHECK_FALSE(fake.sub.read(in()));
    CHECK(fake.sub.outcome() == Outcome::End);
}

TEST_CASE("a sequence below End that never arrives ends Failed after the grace")
{
    FakePublisher fake;
    fake.frame(1);
    fake.end(2);
    CHECK_FALSE(fake.sub.read(in()));
    CHECK(fake.sub.outcome() == Outcome::Failed);
    CHECK(fake.sub.health().failure == "a sequence below End never arrived");
}

TEST_CASE("a frame for another session fails the subscription")
{
    FakePublisher fake;
    fake.frame(0, 1);
    CHECK_FALSE(fake.sub.read(in()));
    CHECK(fake.sub.outcome() == Outcome::Failed);
    CHECK(fake.sub.health().failure.find("invalid frame") != std::string::npos);
}

// The Close fence: once an Open is accepted, the publisher holds a row until the session closes.
TEST_CASE("a start that fails after an accepted Open closes the session the Open made")
{
    Publisher publisher(description(), limits(1)); // one session row
    auto pending = transport::prepare(transport::parse_ucx_stream(transport::ucx_stream(publisher)),
                                      true, options());
    wire::Reply reply;
    REQUIRE(wire::parse(transport::handle(publisher, pending.open_message()), reply));
    REQUIRE(reply.status == wire::Ok);
    reply.address_bytes = 0; // without the publisher's address, start cannot make its endpoint
    Closes closes;
    CHECK_THROWS(std::move(pending).start(wire::format(reply), in(), closes.closer(&publisher)));
    CHECK(closes.sessions.size() == 1);
    // refused with no-session if the row were kept
    auto sub = testing::subscribe(publisher, testing::Delivery::Every, options());
    publish_one(publisher);
    CHECK(sub.read(in()));
}

TEST_CASE("a start with no Ready by its deadline sends Close for its session")
{
    test::RawPeer peer; // answers the Open but never sends Ready
    auto pending = transport::prepare({description(), limits(), 7}, true, options());
    wire::Request open;
    REQUIRE(wire::parse(pending.open_message(), open) == wire::Ok);
    wire::Reply reply{wire::Ok};
    reply.address_bytes = std::uint16_t(peer.worker.address().size());
    std::ranges::copy(peer.worker.address(), reply.address.begin());
    Closes closes;
    CHECK_THROWS(std::move(pending).start(wire::format(reply), in(1s), closes.closer()));
    CHECK(closes.sessions == std::vector{open.open->session});
}
