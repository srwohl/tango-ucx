// SPDX-FileCopyrightText: 2026 Copyright contributors to the tango-ucx project
// SPDX-License-Identifier: LGPL-3.0-or-later
#include "fixtures/fork.h"
#include "fixtures/pair.h"
#include <catch2/catch_test_macros.hpp>
#include <catch2/generators/catch_generators.hpp>
#include <tango-ucx/testing.h>

#include <csignal>
#include <cstdlib>
#include <sys/wait.h>
#include <thread>
#include <vector>

using namespace TangoUcx;
using namespace std::chrono_literals;
using testing::Close;
using testing::Delivery;

namespace
{
constexpr auto k_quiet = 500ms; // the bound of a check that the device stays held
// A subscription whose Close never reaches the publisher: it is gone without one.
Subscription lost(Publisher &publisher, Delivery delivery, SubscriptionOptions options)
{
    return testing::subscribe(publisher, delivery, std::move(options), 0, Close::Lost);
}
} // namespace

TEST_CASE("forced close preserves ownership around a large in-flight receive")
{
    Description d{Element::U8, {1ull << 20}, 0, {}};
    PublisherLimits limits;
    limits.budget = 5ull << 20;
    limits.max_sessions = 1;
    limits.allow_every = true;
    Publisher publisher(d, limits);
    auto quarantined_before = publisher.health().quarantined_bytes;
    SubscriptionOptions options;
    options.budget = 3ull << 20;
    options.batch = 1;
    options.max_wait = std::chrono::microseconds(0);
    auto sub = lost(publisher, Delivery::Every, options);
    publisher.ucx_start();
    for(std::uint64_t i = 0; i < 2; ++i)
    {
        auto slot = publisher.acquire(test::deadline());
        REQUIRE(slot);
        std::memset(slot->payload().data(), 0x49, slot->payload().size());
        std::move(*slot).publish(i + 5);
    }
    auto until = std::chrono::steady_clock::now() + std::chrono::seconds(2);
    while(std::chrono::steady_clock::now() < until && sub.health().slots_held < 2)
        std::this_thread::yield();
    CHECK(sub.health().slots_held == 2);
    sub.close(std::chrono::steady_clock::now());
    // Its rings are kept while UCX may still write them, or the close was clean.
    auto quarantined_after = publisher.health().quarantined_bytes;
    CHECK((quarantined_after > quarantined_before || sub.outcome() == Outcome::Cancelled));
    publisher.finish();
}

namespace
{
// Runs a case once for each way UCX finds a dead peer: over shared memory it checks the peer's
// process, over tcp it sees the socket close. The setting ends with the case.
struct PeerTransport
{
    std::string tls = GENERATE(as<std::string>{}, "all", "tcp");
    PeerTransport()
    {
        // UCX's CMA probe overwrites its iovec. The sanitizer's syscall interceptor then
        // rereads that overwritten descriptor and reports memory the syscall never touched.
#if defined(__SANITIZE_ADDRESS__) || defined(__SANITIZE_THREAD__)
        if(tls == "all")
            tls = "^cma";
#endif
        ::setenv("TANGO_UCX_UCX_TLS", tls.c_str(), 1);
    }
    ~PeerTransport()
    {
        ::unsetenv("TANGO_UCX_UCX_TLS");
    }
};
} // namespace

TEST_CASE("a subscriber killed with SIGKILL is detected through the UCX peer endpoint")
{
    PeerTransport peer;
    const auto &tls = peer.tls;
    test::Forked child;
    if(child.pid == 0)
    {
        auto stream = test::read_text(child.in());
        if(stream.empty())
            ::_exit(2);
        try
        {
            auto pending = testing::prepare(stream, Delivery::Every, test::small_options());
            if(!test::write_text(child.out(), pending.open_message()))
                ::_exit(3);
            auto reply = test::read_text(child.in());
            if(reply.empty())
                ::_exit(4);
            auto sub = std::move(pending).start(reply, test::deadline(std::chrono::seconds(10)));
            if(!test::write_text(child.out(), sub.health().transport))
                ::_exit(5);
            for(;;)
                ::pause();
        }
        catch(...)
        {
            ::_exit(6);
        }
    }
    Publisher publisher(test::small_description(), test::small_limits(2));
    REQUIRE(test::write_text(child.out(), testing::ucx_stream(publisher)));
    auto open = test::read_text(child.in());
    REQUIRE_FALSE(open.empty());
    REQUIRE(test::write_text(child.out(), testing::command(publisher, open)));
    auto transport = test::read_text(child.in());
    REQUIRE_FALSE(transport.empty());
    INFO("UCX_TLS=" << tls << ", subscriber transport=" << transport);
    if(tls == "tcp")
        CHECK(transport.find("tcp") != std::string::npos);
    REQUIRE(child.kill());
    publisher.ucx_start();
    auto until = test::deadline(std::chrono::seconds(12));
    Health h;
    std::uint32_t sends = 0;
    while(std::chrono::steady_clock::now() < until && sends < 1024)
    {
        h = publisher.health();
        if(h.failed_every)
            break;
        auto slot =
            publisher.acquire(std::chrono::steady_clock::now() + std::chrono::milliseconds(20));
        if(slot)
        {
            std::memset(slot->payload().data(), 0x31, slot->payload().size());
            std::move(*slot).publish(sends);
            ++sends;
        }
    }
    while(!h.failed_every && std::chrono::steady_clock::now() < until)
    {
        h = publisher.health();
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }
    INFO("published after subscriber death=" << sends << " failed every=" << h.failed_every);
    CHECK(h.failed_every == 1);
    publisher.finish();
}

TEST_CASE("a publisher killed with SIGKILL ends an every subscription Failed after its last frame")
{
    PeerTransport peer;
    const auto &tls = peer.tls;
    test::Forked child;
    if(child.pid == 0)
    {
        try
        {
            Publisher publisher(test::small_description(), test::small_limits(1));
            if(!test::write_text(child.out(), testing::ucx_stream(publisher)))
                ::_exit(2);
            auto open = test::read_text(child.in());
            if(open.empty() || !test::write_text(child.out(), testing::command(publisher, open)))
                ::_exit(3);
            publisher.ucx_start();
            for(;;) // until killed; an every session holds the device while its ring is full
                if(auto slot = publisher.acquire(test::deadline()))
                    std::move(*slot).publish();
        }
        catch(...)
        {
            ::_exit(4);
        }
    }
    auto stream = test::read_text(child.in());
    REQUIRE_FALSE(stream.empty());
    auto pending = testing::prepare(stream, Delivery::Every, test::small_options());
    REQUIRE(test::write_text(child.out(), pending.open_message()));
    auto reply = test::read_text(child.in());
    REQUIRE_FALSE(reply.empty());
    auto sub = std::move(pending).start(reply, test::deadline());
    INFO("UCX_TLS=" << tls << ", subscriber transport=" << sub.health().transport);
    std::vector<std::uint64_t> indices;
    auto take = [&](const Batch &batch)
    {
        for(std::size_t i = 0; i < batch.frames(); ++i)
            indices.push_back(batch.index(i));
    };
    while(indices.size() < 3)
    {
        auto batch = sub.read(test::deadline());
        REQUIRE(batch);
        take(*batch);
    }
    REQUIRE(child.kill());
    auto until = test::deadline(std::chrono::seconds(12));
    while(!sub.outcome() && std::chrono::steady_clock::now() < until)
        if(auto batch = sub.read(until))
            take(*batch);
    REQUIRE(sub.outcome() == Outcome::Failed);
    auto h = sub.health();
    INFO("failure=" << h.failure);
    CHECK_FALSE(h.failure.empty());
    CHECK(h.last_index == indices.back());
    for(std::size_t i = 1; i < indices.size(); ++i)
        CHECK(indices[i] == indices[i - 1] + 1);
    sub.close(test::deadline(std::chrono::seconds(1)));
}

// Over shared memory, a peer that destroyed its worker while its process lives fires no PEER
// error, and eager sends to it still complete Ok: only credit would show it is gone.
TEST_CASE("a latest subscription gone without its Close never holds the device")
{
    Publisher publisher(test::small_description(), test::small_limits(1));
    auto sub = lost(publisher, Delivery::Latest, {.budget = 128ull << 10});
    test::publish_one(publisher);
    REQUIRE(sub.read(test::deadline()));
    std::uint32_t depth = 0;
    REQUIRE(test::eventually([&] { return (depth = sub.health().slots_free) > 0; }));
    sub.close(test::deadline()); // no UcxClose: forced close, worker and context destroyed
    publisher.ucx_start();
    for(auto n = 4 * depth; n; --n)
    {
        auto slot = publisher.acquire(test::deadline());
        REQUIRE(slot);
        std::move(*slot).publish();
    }
    CHECK_FALSE(publisher.health().pressure);
}

TEST_CASE("an every subscription gone without its Close holds the device until it is evicted")
{
    auto timeout = GENERATE(0ms, 300ms);
    INFO("pressure_timeout " << timeout.count() << " ms");
    auto limits = test::small_limits(1);
    limits.pressure_timeout = timeout;
    Publisher publisher(test::small_description(), limits);
    auto sub = lost(publisher, Delivery::Every, {.budget = 128ull << 10});
    test::publish_one(publisher);
    REQUIRE(sub.read(test::deadline()));
    std::uint32_t depth = 0;
    REQUIRE(test::eventually(
        [&]
        {
            auto h = sub.health();
            return h.slots_held == 0 && (depth = h.slots_free) > 0;
        }));
    sub.close(test::deadline());
    for(auto n = depth; n; --n) // its ring is full now, and nothing will credit it
        test::publish_one(publisher);
    auto slot = publisher.acquire(std::chrono::steady_clock::now() +
                                  (timeout.count() ? std::chrono::milliseconds(5000) : k_quiet));
    auto h = publisher.health();
    if(timeout.count() == 0)
    {
        CHECK_FALSE(slot); // the device waits for as long as the publisher lives
        CHECK(test::eventually([&] { return (h = publisher.health()).pressure; }));
        CHECK((h.pressure_from != 0 && h.failed_every == 0));
        return;
    }
    CHECK(slot);
    CHECK(test::eventually([&] { return publisher.health().failed_every == 1; }));
    CHECK(test::eventually([&] { return publisher.health().every == 0; }));
}

TEST_CASE("an every subscription gone before its first frame fails that frame's send")
{
    Publisher publisher(test::small_description(), test::small_limits(1));
    auto sub = lost(publisher, Delivery::Every, test::small_options());
    sub.close(test::deadline());
    test::publish_one(publisher); // UCX cannot attach the gone worker's shared memory
    CHECK(test::eventually([&] { return publisher.health().failed_every == 1; }));
    CHECK(test::eventually([&] { return publisher.health().every == 0; }));
}
