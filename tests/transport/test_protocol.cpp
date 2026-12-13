// SPDX-FileCopyrightText: 2026 Copyright contributors to the tango-ucx project
// SPDX-License-Identifier: LGPL-3.0-or-later
//
// A fake peer that breaks the protocol, as no real one would: what a publisher and a
// subscription do with it.
#include "fixtures/pair.h"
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
PublisherLimits limits(std::uint32_t sessions = 1, std::uint64_t budget = 8ull << 20)
{
    return {.budget = budget, .max_sessions = sessions, .allow_every = true};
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
        auto pending = transport::prepare({description(), limits(), 7}, options());
        auto reply = peer.accept(pending.open_message());
        sub = std::move(pending).start(reply, in(), {});
    }
    void frame(std::uint64_t sequence, std::uint64_t session_offset = 0, std::uint64_t position = 0)
    {
        wire::FrameMessage f{peer.session + session_offset, sequence, 128, sequence, 1, position};
        f.record_bytes = 8;
        std::array<std::byte, 56> header;
        std::array<std::byte, 128> payload{};
        wire::encode_into(header, f);
        peer.send(wire::Frame, header, payload);
    }
    void end(std::uint64_t sequences)
    {
        peer.send(wire::End, wire::encode(wire::EndMessage{peer.session, sequences, sequences}));
    }
};
// A subscription to an opaque stream whose publisher is a RawPeer, which sends frames by hand.
struct OpaqueFake
{
    test::RawPeer peer;
    Subscription sub;
    std::uint64_t ring = 0;
    OpaqueFake()
    {
        auto pending = transport::prepare({test::opaque_description(), limits(), 7}, options());
        wire::Request r;
        REQUIRE(wire::parse(pending.open_message(), r) == wire::Ok);
        ring = r.open->ring_bytes;
        auto reply = peer.accept(pending.open_message());
        sub = std::move(pending).start(reply, in(), {});
    }
    // The frame its sequence makes, with the position in the packed ring that its header states.
    void frame(std::uint64_t sequence, std::size_t bytes, std::uint64_t position)
    {
        wire::FrameMessage f{peer.session, sequence, bytes, sequence, 1, position};
        f.record_bytes = 8;
        std::array<std::byte, 56> header;
        std::vector<std::byte> payload(bytes);
        for(std::size_t i = 0; i < bytes; ++i)
            payload[i] = test::opaque_byte(sequence, i);
        peer.send(wire::Frame, {header.data(), wire::encode_into(header, f)}, payload);
    }
    std::string failure()
    {
        while(sub.read(in())) // what landed before the bad frame is still delivered
        {
        }
        CHECK(sub.outcome() == Outcome::Failed);
        return sub.health().failure;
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

// The Close fence: once an Open is accepted, the publisher holds a row until the session closes.
TEST_CASE("a start that fails after an accepted Open closes the session the Open made")
{
    Publisher publisher(description(), limits(1)); // one session row
    auto pending = transport::prepare(transport::parse_ucx_stream(transport::ucx_stream(publisher)),
                                      options());
    wire::Reply reply;
    REQUIRE(wire::parse(transport::handle(publisher, pending.open_message()), reply));
    REQUIRE(reply.status == wire::Ok);
    reply.address_bytes = 0; // without the publisher's address, start cannot make its endpoint
    Closes closes;
    CHECK_THROWS(std::move(pending).start(wire::format(reply), in(), closes.closer(&publisher)));
    CHECK(closes.sessions.size() == 1);
    // refused with no-session if the row were kept
    auto sub = testing::subscribe(publisher, options());
    publish_one(publisher);
    CHECK(sub.read(in()));
}

TEST_CASE("a start with no Ready by its deadline sends Close for its session")
{
    test::RawPeer peer; // answers the Open but never sends Ready
    auto pending = transport::prepare({description(), limits(), 7}, options());
    wire::Request open;
    REQUIRE(wire::parse(pending.open_message(), open) == wire::Ok);
    wire::Reply reply{wire::Ok};
    reply.address_bytes = std::uint16_t(peer.worker.address().size());
    std::ranges::copy(peer.worker.address(), reply.address.begin());
    Closes closes;
    CHECK_THROWS(std::move(pending).start(wire::format(reply), in(1s), closes.closer()));
    CHECK(closes.sessions == std::vector{open.open->session});
}

TEST_CASE("a packed ring takes frames whose headers arrive out of sequence, each where its "
          "publisher states")
{
    OpaqueFake fake;
    const std::size_t bytes[] = {100, 2000, 7, 300}; // one directly after the other
    const std::uint64_t at[] = {0, 100, 2100, 2107};
    for(auto q : {2, 0, 3, 1})
        fake.frame(q, bytes[q], at[q]);
    const std::byte *first = nullptr;
    for(std::uint64_t q = 0; q < 4; ++q)
    {
        auto batch = fake.sub.read(in());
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

TEST_CASE("a publisher that sends more bytes than were credited, a frame placed on another or "
          "across the ring's end, or one of no length or over the maximum, fails the subscription")
{
    const std::size_t max = 64 << 10;
    SECTION("more bytes than the ring has")
    {
        OpaqueFake fake;
        auto fit = fake.ring / max;
        for(std::uint64_t q = 0; q <= fit; ++q)
            fake.frame(q, max, q * max);
        std::vector<Batch> held; // nothing is released, so nothing is credited
        for(std::uint64_t q = 0; q < fit; ++q)
        {
            auto batch = fake.sub.read(in());
            REQUIRE(batch);
            CHECK(batch->payload(0).size() == max);
            held.push_back(std::move(*batch));
        }
        CHECK(fake.failure().find("invalid frame") != std::string::npos);
    }
    SECTION("for another session")
    {
        FakePublisher fake;
        fake.frame(0, 1);
        CHECK_FALSE(fake.sub.read(in()));
        CHECK(fake.sub.outcome() == Outcome::Failed);
        CHECK(fake.sub.health().failure.find("invalid frame") != std::string::npos);
    }
    SECTION("in an array stream, at a position: each frame there has a slot of its own")
    {
        FakePublisher fake;
        fake.frame(0, 0, 128);
        CHECK_FALSE(fake.sub.read(in()));
        CHECK(fake.sub.outcome() == Outcome::Failed);
        CHECK(fake.sub.health().failure.find("invalid frame") != std::string::npos);
    }
    SECTION("across the ring's end, within the bytes Credit returned")
    {
        OpaqueFake fake;
        fake.frame(0, 100, 0);
        REQUIRE(fake.sub.read(in())); // released at once, and credited
        REQUIRE(test::eventually([&] { return fake.sub.health().slots_held == 0; }));
        fake.frame(2, 100, fake.ring - 50);
        CHECK(fake.failure().find("invalid frame") != std::string::npos);
    }
    struct Sent
    {
        std::uint64_t sequence;
        std::size_t bytes;
        std::uint64_t at;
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
            {"no bytes", {{0, 0, 0}}}})
        SECTION(name)
        {
            OpaqueFake fake;
            for(const auto &f : sent)
                fake.frame(f.sequence, f.bytes, f.at);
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
    REQUIRE(wire::decode(peer.got.back().second, 8, second));
    CHECK((second.sequence == 1 && second.position == 100));
    CHECK(peer.count(wire::End) == 0);
    credit = wire::encode(wire::CreditMessage{peer.session, 2, 301});
    peer.send(wire::Credit, credit);
    REQUIRE(peer.progress_until([&] { return peer.count(wire::End) == 1; }));
    wire::EndMessage end;
    REQUIRE(wire::decode(peer.got.back().second, end));
    CHECK(end.reason == wire::Protocol);
}

TEST_CASE("a latest session whose send never completes holds a copy, not the source log: the "
          "device and an every subscriber go on, and later frames skip it")
{
    Publisher publisher(test::opaque_description(1 << 20), limits(2, 16ull << 20));
    auto every = testing::subscribe(publisher, options());
    test::RawPeer viewer; // a viewer on a slow link: it stops progressing once it is Ready
    REQUIRE(viewer.open(publisher, false, 4, 4 * (1ull << 20)) == wire::Ok);
    REQUIRE(viewer.progress_until([&] { return viewer.count(wire::Ready) == 1; }));
    const std::uint64_t frames =
        4 * (16ull << 20) / ((1ull << 20) / 2); // about four laps of the log
    for(std::uint64_t i = 0; i < frames; ++i)
    {
        // A rendezvous size, so the send to the viewer waits for it.
        REQUIRE(test::publish_opaque(publisher, (1ull << 20) / 2, i, in(1s), true));
        auto batch = every.read(in());
        REQUIRE(batch);
        REQUIRE(test::is_opaque_frame(*batch, 0, (1ull << 20) / 2, i));
    }
    CHECK(publisher.health().skipped >= frames - 2);
    CHECK_FALSE(publisher.health().pressure);
}
