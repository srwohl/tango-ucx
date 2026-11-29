// SPDX-FileCopyrightText: 2026 Copyright contributors to the tango-ucx project
// SPDX-License-Identifier: LGPL-3.0-or-later
//
// What a trace shows of a stream, read back from its file as a watcher would. Built only with
// -DTANGO_UCX_TRACE=ON.
#include "fixtures/pair.h"
#include <trace.h>

#include <catch2/catch_test_macros.hpp>
#include <catch2/generators/catch_generators.hpp>

#include <cstdlib>
#include <filesystem>
#include <optional>
#include <set>

using namespace TangoUcx;
using transport::trace::Entry;
using transport::trace::Event;

namespace
{
// The file is opened at the first event, so the directory is set before any.
const std::string &trace_file()
{
    static const std::string file = []
    {
        char dir[] = "/tmp/tango-ucx-trace-XXXXXX";
        if(!::mkdtemp(dir))
            throw std::runtime_error("mkdtemp failed");
        ::setenv("TANGO_UCX_TRACE_DIR", dir, 1);
        transport::trace::emit(Event::Phase, 0, 0);
        return transport::trace::path();
    }();
    return file;
}

std::optional<std::size_t> find(const std::vector<Entry> &entries, std::size_t before,
                                auto match)
{
    for(auto at = std::min(before, entries.size()); at-- > 0;)
        if(match(entries[at]))
            return at;
    return {};
}
std::optional<std::size_t> first(const std::vector<Entry> &entries, auto match)
{
    for(std::size_t at = 0; at < entries.size(); ++at)
        if(match(entries[at]))
            return at;
    return {};
}
// Grants go round the source ring in order: a grant passes over only slots that are busy,
// granted and not yet routed, or still sending. Waiting for room does not move it on.
void check_grant_order(const std::vector<Entry> &entries, std::uint64_t instance)
{
    std::uint32_t slot_count = 0;
    std::set<std::uint64_t> sessions_of_instance;
    for(const auto &e : entries)
    {
        if(e.event == Event::InstanceBegin && e.key == instance)
            slot_count = e.c;
        if(e.event == Event::Open && e.a == instance)
            sessions_of_instance.insert(e.key);
    }
    REQUIRE(slot_count > 0);
    std::vector<bool> granted(slot_count);
    std::vector<std::uint64_t> sends(slot_count);
    std::optional<std::uint32_t> previous;
    for(const auto &e : entries)
    {
        bool mine = e.key == instance;
        if(e.event == Event::Grant && mine)
        {
            if(previous)
                for(auto s = (*previous + 1) % slot_count; s != e.c; s = (s + 1) % slot_count)
                {
                    INFO("grant of slot " << e.c << " passed over slot " << s);
                    CHECK((granted[s] || sends[s]));
                }
            granted[e.c] = true;
            previous = e.c;
        }
        else if((e.event == Event::Route || e.event == Event::RouteCancelled ||
                 e.event == Event::Ungrant) && mine)
        {
            granted[e.c] = false;
            if(e.event == Event::Route)
                sends[e.c] = e.b;
        }
        else if(e.event == Event::SendDone && sessions_of_instance.count(e.key) && sends[e.c])
            --sends[e.c];
    }
}
} // namespace

TEST_CASE("a trace shows each frame from grant to release, in order")
{
    const auto &file = trace_file();
    REQUIRE_FALSE(file.empty());
    const std::uint32_t frames = 24;
    const std::uint32_t batch = GENERATE(1u, 3u);

    Publisher publisher(test::small_description(), test::small_limits());
    auto options = test::small_options();
    options.batch = batch;
    auto every = test::subscribe(publisher, true, options);
    auto latest = test::subscribe(publisher, false);
    for(std::uint32_t i = 0; i < frames; ++i)
        test::publish_one(publisher, std::byte(i));
    for(std::uint32_t read = 0; read < frames;)
    {
        auto b = every.read(test::deadline());
        REQUIRE(b);
        read += std::uint32_t(b->frames());
    }
    while(latest.read(test::deadline(std::chrono::seconds(0))))
        ;
    publisher.finish();
    REQUIRE(test::eventually([&] { return every.outcome().has_value(); }));
    std::uint64_t instance = test::offer_of(publisher).instance_id;

    std::vector<Entry> entries;
    std::uint64_t every_session = 0, latest_session = 0;
    auto credited = [&]
    {
        entries = transport::trace::read(file);
        auto open = [&](std::uint32_t delivery)
        {
            auto at = find(entries, entries.size(), [&](const Entry &e)
                           { return e.event == Event::Open && e.a == instance && e.c == delivery; });
            return at ? entries[*at].key : 0;
        };
        every_session = open(1);
        latest_session = open(0);
        return every_session &&
               find(entries, entries.size(), [&](const Entry &e)
                    { return e.event == Event::CreditIn && e.key == every_session && e.a == frames; });
    };
    REQUIRE(test::eventually(credited));
    auto is = [](Event event, std::uint64_t key) { return [=](const Entry &e) { return e.event == event && e.key == key; }; };

    auto sub_open = first(entries, is(Event::SubOpen, every_session));
    REQUIRE(sub_open);
    CHECK(entries[*sub_open].b == batch);

    for(std::uint64_t index = 0; index < frames; ++index)
    {
        INFO("frame index " << index);
        auto route = first(entries, [&](const Entry &e)
                           { return e.event == Event::Route && e.key == instance && e.a == index; });
        REQUIRE(route);
        auto slot = entries[*route].c;
        auto same_slot = [&](Event event)
        { return [=](const Entry &e) { return e.event == event && e.key == instance && e.c == slot; }; };
        auto publish = find(entries, *route, same_slot(Event::Publish));
        REQUIRE(publish);
        auto acquire = find(entries, *publish, same_slot(Event::Acquire));
        REQUIRE(acquire);
        REQUIRE(find(entries, *acquire, same_slot(Event::Grant)));

        auto send = first(entries, [&](const Entry &e)
                          { return e.event == Event::Send && e.key == every_session && e.a == index; });
        REQUIRE(send);
        CHECK(*send > *route);
        CHECK(entries[*send].b == index); // nothing is skipped, so the sequence is the frame index
        auto arrive = first(entries, [&](const Entry &e)
                            { return e.event == Event::Arrive && e.key == every_session && e.b == index; });
        REQUIRE(arrive);
        CHECK(*arrive > *send);
        auto in = [&](Event event)
        {
            return [=](const Entry &e)
            { return e.event == event && e.key == every_session && e.a <= index && index < e.a + e.b; };
        };
        auto batched = first(entries, in(Event::Batch));
        REQUIRE(batched);
        CHECK(*batched > *arrive);
        auto released = first(entries, in(Event::Release));
        REQUIRE(released);
        CHECK(*released > *batched);

        // A latest session either receives a frame or skips it.
        auto sent_latest = first(entries, [&](const Entry &e)
                                 { return e.event == Event::Send && e.key == latest_session && e.a == index; });
        auto skipped = first(entries, [&](const Entry &e)
                             { return e.event == Event::Skip && e.key == latest_session && e.a == index; });
        CHECK(sent_latest.has_value() != skipped.has_value());
    }

    auto started = first(entries, [&](const Entry &e) { return e.event == Event::Phase && e.key == instance && e.a == 1; });
    auto ended = first(entries, [&](const Entry &e) { return e.event == Event::Phase && e.key == instance && e.a == 3; });
    auto begun = first(entries, is(Event::InstanceBegin, instance));
    REQUIRE(begun);
    REQUIRE(started);
    REQUIRE(ended);
    CHECK(*begun < *started);
    CHECK(*started < *ended);
    check_grant_order(entries, instance);

    // Once the instance has ended, each grant was taken by the device or taken back.
    std::int64_t open_grants = 0;
    for(const auto &e : entries)
        if(e.key == instance)
            open_grants += e.event == Event::Grant ? 1
                           : e.event == Event::Acquire || e.event == Event::Ungrant ? -1
                                                                                     : 0;
    CHECK(open_grants == 0);
    auto end_in = first(entries, is(Event::EndIn, every_session));
    REQUIRE(end_in);
    CHECK(entries[*end_in].a == frames);
    CHECK(first(entries, [&](const Entry &e) { return e.event == Event::ArenaAllocated && e.key == entries[*begun].a; }));

    every.close(test::deadline());
    latest.close(test::deadline());
}

TEST_CASE("grants that wait for room still go round the source ring in order")
{
    const auto &file = trace_file();
    const std::uint32_t frames = 40;
    Publisher publisher(test::small_description(), test::small_limits());
    auto options = test::small_options();
    options.budget = 120 << 10; // a few receive slots, so the publisher keeps waiting for room
    auto subscription = test::subscribe(publisher, true, options);
    std::uint64_t instance = test::offer_of(publisher).instance_id;
    std::jthread device(
        [&]
        {
            for(std::uint32_t i = 0; i < frames; ++i)
                test::publish_one(publisher, std::byte(i));
        });
    for(std::uint32_t read = 0; read < frames;)
    {
        auto b = subscription.read(test::deadline());
        REQUIRE(b);
        read += std::uint32_t(b->frames());
        std::this_thread::sleep_for(std::chrono::milliseconds(5)); // loop passes go by meanwhile
    }
    device.join();
    publisher.finish();
    REQUIRE(test::eventually([&] { return subscription.outcome().has_value(); }));
    check_grant_order(transport::trace::read(file), instance);
    subscription.close(test::deadline());
}
