// SPDX-FileCopyrightText: 2026 Copyright contributors to the tango-ucx project
// SPDX-License-Identifier: LGPL-3.0-or-later
//
// What a publisher or a subscription refuses to be made with, and what the refusal names.
#include <catch2/catch_test_macros.hpp>
#include <catch2/matchers/catch_matchers_string.hpp>
#include <tango-ucx/testing.h>

#include <nlohmann/json.hpp>

#include <string>

using namespace TangoUcx;
using Catch::Matchers::ContainsSubstring;
using testing::Delivery;

TEST_CASE("a configuration that cannot be planned is refused, and the refusal names why")
{
    Description tiny{Element::U8, {1}}, big{Element::U8, {1ull << 20}};
    // A stream as a publisher of `d` would state it, for a subscriber's refusals.
    Publisher stated(tiny, {.budget = 8ull << 20, .max_sessions = 1, .allow_every = true});
    auto stream_of = [&](const Description &d)
    {
        auto j = nlohmann::json::parse(testing::ucx_stream(stated));
        j["shape"] = d.shape;
        j["field_bytes"] = d.field_bytes;
        return j.dump();
    };
    struct Row
    {
        const char *name;
        Description d;
        std::uint64_t budget;
        std::uint32_t sessions, batch;
        const char *publisher, *subscription; // the refusal each side names; null leaves it out
    };
    const std::uint64_t gib = 1ull << 30;
    const Row rows[] = {
        {"shape product overflows", {Element::U8, {~0ull, 2}}, gib, 1, 1, "overflows", "overflows"},
        {"2 GiB + 1", {Element::U8, {(1ull << 31) + 1}}, gib, 1, 1, "over 2 GiB", "over 2 GiB"},
        {"1,025 field bytes", {Element::U8, {1}, 1025}, gib, 1, 1, "over 1,024", "not a valid"},
        {"budget below the fixed part", tiny, 1024, 1, 1, "holds 0 source slots", "holds 0 frames"},
        {"D below 2 batches", big, 6ull << 20, 1, 4, nullptr, "two batches of 4"},
        {"slots < rows + 2", big, 32ull << 20, 64, 1, "64 sessions need 66", nullptr},
        {"M = 65", tiny, gib, 65, 1, "must be 1 to 64", nullptr},
    };
    for(const auto &row : rows)
    {
        INFO(row.name);
        if(row.publisher)
            CHECK_THROWS_WITH(Publisher(row.d, {.budget = row.budget,
                                                .max_sessions = row.sessions,
                                                .allow_every = true}),
                              ContainsSubstring(row.publisher));
        if(row.subscription)
            CHECK_THROWS_WITH(testing::prepare(stream_of(row.d), Delivery::Every,
                                               {.budget = row.budget, .batch = row.batch}),
                              ContainsSubstring(row.subscription));
    }

    // The refusal names what two batches need: exactly that budget plans them, a byte less does
    // not.
    SubscriptionOptions two{.budget = 6ull << 20, .batch = 4};
    std::string why;
    try
    {
        testing::prepare(stream_of(big), Delivery::Latest, two);
    }
    catch(const std::invalid_argument &e)
    {
        why = e.what();
    }
    REQUIRE(why.find("two batches of 4 need ") != std::string::npos);
    two.budget = std::stoull(why.substr(why.find(" need ") + 6));
    CHECK_NOTHROW(testing::prepare(stream_of(big), Delivery::Latest, two));
    --two.budget;
    CHECK_THROWS_AS(testing::prepare(stream_of(big), Delivery::Latest, two), std::invalid_argument);
}
