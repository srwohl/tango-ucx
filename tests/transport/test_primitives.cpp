// SPDX-FileCopyrightText: 2026 Copyright contributors to the tango-ucx project
// SPDX-License-Identifier: LGPL-3.0-or-later
//
// The hard concurrent primitives, which no public test reaches reliably: their contract only,
// never a constant or an fd.
#include <catch2/catch_test_macros.hpp>
#include <catch2/generators/catch_generators.hpp>
#include <catch2/generators/catch_generators_range.hpp>
#include <tables.h>

#include <atomic>
#include <random>
#include <thread>

using namespace TangoUcx;
using namespace TangoUcx::transport;
using namespace std::chrono_literals;

namespace
{
Deadline in(std::chrono::milliseconds n)
{
    return std::chrono::steady_clock::now() + n;
}
wire::Request close_request(std::uint64_t session)
{
    wire::Request r;
    r.close.session = session;
    return r;
}
} // namespace

TEST_CASE("IndexRing hands out indices in order, and a signal reaches every caller that waits")
{
    IndexRing ring;
    ring.reserve(3);
    for(std::uint32_t i = 0; i < 4; ++i) // across the wrap
    {
        ring.push(i);
        ring.push(i + 10);
        CHECK(ring.try_pop() == int(i));
        CHECK(ring.try_pop() == int(i + 10));
        CHECK(ring.try_pop() == -1);
    }
    // A deadline that has passed still gives a queued index, and otherwise does not wait.
    ring.push(5);
    CHECK(ring.pop_until(in(-1s), [] { return false; }) == 5);
    CHECK(ring.pop_until(in(-1s), [] { return false; }) == -1);
    // A caller without a deadline is woken by a push from another thread.
    std::jthread pusher([&] { ring.push(7); });
    CHECK(ring.pop_until(Deadline::max(), [] { return false; }) == 7);
    pusher.join();

    std::atomic<bool> ended{false};
    std::atomic<int> asked{0}, returned{0};
    auto done = [&] { return ++asked, ended.load(); };
    {
        std::jthread first([&] { returned += ring.pop_until(in(5s), done) == -1; });
        std::jthread second([&] { returned += ring.pop_until(in(5s), done) == -1; });
        while(asked < 2)
            std::this_thread::yield();
        ended = true;
        ring.signal();
        CHECK(ring.try_pop() == -1); // takes no index, and no wake either
    }
    CHECK(returned == 2);
    // A caller that comes after the end is told without a signal of its own.
    auto start = std::chrono::steady_clock::now();
    CHECK(ring.pop_until(in(5s), done) == -1);
    CHECK(std::chrono::steady_clock::now() - start < 1s);
}

// An acquire or a read that comes after the end must not take the wake of one that waits, and
// nor must a clear: that one would sleep to its deadline. The window is short, so many rounds.
TEST_CASE(
    "a caller that comes after a signal, and a clear, leave the wake to the caller that waits")
{
    std::uint32_t delay = 1;
    for(int round = 0; round < 4000; ++round)
    {
        IndexRing ring;
        ring.reserve(2);
        std::atomic<bool> ended{false}, woken{false};
        auto done = [&] { return ended.load(); };
        auto start = std::chrono::steady_clock::now();
        std::jthread waiter(
            [&]
            {
                (void)ring.pop_until(start + 2s, done);
                woken = std::chrono::steady_clock::now() - start < 1s;
            });
        delay = delay * 1664525u + 1013904223u; // the waiter is at a different point each round
        for(auto until = start + std::chrono::microseconds(delay >> 24);
            std::chrono::steady_clock::now() < until;)
        {
        }
        ended = true;
        ring.signal();
        if(round % 2)
            ring.clear();
        else
            CHECK(ring.pop_until(start + 2s, done) == -1);
        waiter.join();
        REQUIRE(woken);
    }
}

// The loop answers late or not at all, and callers give up at random. Whatever happened, every
// entry is free again, so as many fresh callers as the table holds are all answered.
TEST_CASE("ControlTable frees the entries of callers that gave up")
{
    auto seed = GENERATE(range(0, 4));
    INFO("seed " << seed);
    std::mt19937 random(seed);
    auto pick = [&](int low, int high) { return std::uniform_int_distribution(low, high)(random); };
    ControlTable table;
    std::atomic<bool> prompt{false};
    std::atomic<int> clean_passes{0}; // passes, once prompt, that left no entry unanswered
    std::jthread loop(
        [&, delays = std::vector<int>(64, 0)](std::stop_token stop) mutable
        {
            std::mt19937 r(seed + 100);
            for(auto &d : delays)
                d = std::uniform_int_distribution(0, 3000)(r);
            std::vector<std::pair<ControlEntry *, Deadline>> taken;
            std::size_t next = 0;
            while(!stop.stop_requested())
            {
                table.drain(
                    [&](ControlEntry &e)
                    {
                        auto delay = prompt ? 0 : delays[next++ % delays.size()];
                        taken.emplace_back(&e, std::chrono::steady_clock::now() +
                                                   std::chrono::microseconds(delay));
                    });
                auto now = std::chrono::steady_clock::now();
                std::erase_if(taken,
                              [&](auto &t)
                              {
                                  if(t.second > now)
                                      return false;
                                  table.reply(*t.first, {wire::Ok});
                                  return true;
                              });
                if(prompt && taken.empty())
                    ++clean_passes;
            }
        });
    {
        std::vector<std::jthread> callers;
        for(int i = 0; i < 16; ++i)
            callers.emplace_back(
                [&, wait = pick(0, 3000)]
                {
                    auto s = table
                                 .call(close_request(1), std::chrono::steady_clock::now() +
                                                             std::chrono::microseconds(wait))
                                 .status;
                    CHECK((s == wire::Ok || s == wire::Timeout || s == wire::Busy));
                });
    }
    prompt = true;
    while(clean_passes < 2)
        std::this_thread::yield();
    std::vector<std::jthread> fresh;
    std::atomic<int> answered{0};
    for(std::size_t i = 0; i < table.entries.size(); ++i)
        fresh.emplace_back(
            [&] { answered += table.call(close_request(1), in(5s)).status == wire::Ok; });
    fresh.clear();
    CHECK(answered == int(table.entries.size()));
}
