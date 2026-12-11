// SPDX-FileCopyrightText: 2026 Copyright contributors to the tango-ucx project
// SPDX-License-Identifier: LGPL-3.0-or-later
//
// A fake peer that breaks the protocol, as no real one would: what a publisher and a
// subscription do with it.
#include "fixtures/raw_peer.h"
#include <catch2/catch_test_macros.hpp>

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
template <class Done> bool eventually(Done done)
{
    for(auto until = in(10s); !done(); std::this_thread::sleep_for(5ms))
        if(std::chrono::steady_clock::now() > until)
            return done();
    return true;
}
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
