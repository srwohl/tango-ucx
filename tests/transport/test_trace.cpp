// SPDX-FileCopyrightText: 2026 Copyright contributors to the tango-ucx project
// SPDX-License-Identifier: LGPL-3.0-or-later
//
// What a trace shows of a stream, read back from its file as a watcher would. Not built with
// -DTANGO_UCX_TRACE=OFF.
#include "fixtures/pair.h"
#include <tango-ucx/testing.h>
#include <trace.h>

#include <catch2/catch_test_macros.hpp>

#include <cstdlib>
#include <filesystem>
#include <nlohmann/json.hpp>

#include <optional>

using namespace TangoUcx;
using transport::trace::Entry;
using transport::trace::Event;

namespace
{
// The file is opened at the first event, so the directory is set before any.
const std::string &trace_file()
{
    struct Folder
    {
        char dir[28] = "/tmp/tango-ucx-trace-XXXXXX";
        std::string file;
        Folder()
        {
            if(!::mkdtemp(dir))
                throw std::runtime_error("mkdtemp failed");
            ::setenv("TANGO_UCX_TRACE_DIR", dir, 1);
            transport::trace::emit(Event::Phase, 0, 0);
            file = transport::trace::path();
        }
        ~Folder()
        {
            std::error_code ignored;
            std::filesystem::remove_all(dir, ignored);
        }
    };
    static const Folder folder;
    return folder.file;
}

std::optional<std::size_t> find(const std::vector<Entry> &entries, std::size_t before, auto match)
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
} // namespace

// The smoke test of the trace: each frame of an every session, from grant to release.
TEST_CASE("a trace shows each frame from grant to release, in order")
{
    const auto &file = trace_file();
    REQUIRE_FALSE(file.empty());
    const std::uint32_t frames = 8;
    Publisher publisher(test::small_description(), test::small_limits());
    auto every = testing::subscribe(publisher, testing::Delivery::Every, test::small_options());
    std::uint64_t instance =
        nlohmann::json::parse(testing::ucx_stream(publisher)).at("instance_id");
    for(std::uint32_t i = 0; i < frames; ++i)
        test::publish_one(publisher, std::byte(i));
    for(std::uint32_t read = 0; read < frames;)
    {
        auto b = every.read(test::deadline());
        REQUIRE(b);
        read += std::uint32_t(b->frames());
    }
    publisher.finish();
    REQUIRE(test::eventually([&] { return every.outcome().has_value(); }));

    std::vector<Entry> entries;
    std::uint64_t session = 0;
    auto credited = [&]
    {
        entries = transport::trace::read(file);
        auto open = find(entries, entries.size(),
                         [&](const Entry &e) { return e.event == Event::Open && e.a == instance; });
        session = open ? entries[*open].key : 0;
        return session &&
               find(entries, entries.size(), [&](const Entry &e)
                    { return e.event == Event::CreditIn && e.key == session && e.a == frames; });
    };
    REQUIRE(test::eventually(credited));
    for(std::uint64_t index = 0; index < frames; ++index)
    {
        INFO("frame index " << index);
        auto route =
            first(entries, [&](const Entry &e)
                  { return e.event == Event::Route && e.key == instance && e.a == index; });
        REQUIRE(route);
        auto slot = entries[*route].c;
        auto same_slot = [&](Event event)
        {
            return [=](const Entry &e)
            { return e.event == event && e.key == instance && e.c == slot; };
        };
        auto publish = find(entries, *route, same_slot(Event::Publish));
        REQUIRE(publish);
        auto acquire = find(entries, *publish, same_slot(Event::Acquire));
        REQUIRE(acquire);
        CHECK(find(entries, *acquire, same_slot(Event::Grant)));
        auto send = first(entries, [&](const Entry &e)
                          { return e.event == Event::Send && e.key == session && e.a == index; });
        REQUIRE(send);
        CHECK(*send > *route);
        auto arrive =
            first(entries, [&](const Entry &e)
                  { return e.event == Event::Arrive && e.key == session && e.b == index; });
        REQUIRE(arrive);
        CHECK(*arrive > *send);
        auto in = [&](Event event)
        {
            return [=](const Entry &e)
            { return e.event == event && e.key == session && e.a <= index && index < e.a + e.b; };
        };
        auto batched = first(entries, in(Event::Batch));
        REQUIRE(batched);
        CHECK(*batched > *arrive);
        auto released = first(entries, in(Event::Release));
        REQUIRE(released);
        CHECK(*released > *batched);
    }
    auto end_in =
        first(entries, [&](const Entry &e) { return e.event == Event::EndIn && e.key == session; });
    REQUIRE(end_in);
    CHECK(entries[*end_in].a == frames);
    every.close(test::deadline());
}
