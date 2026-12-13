// SPDX-FileCopyrightText: 2026 Copyright contributors to the tango-ucx project
// SPDX-License-Identifier: LGPL-3.0-or-later
// Retained parts: declared in a description, written by the device, and received by each session
// before the frames that name them.
#include "fixtures/pair.h"
#include <catch2/catch_test_macros.hpp>
#include <catch2/generators/catch_generators.hpp>
#include <tango-ucx/testing.h>

#include <nlohmann/json.hpp>

#include <algorithm>
#include <cstring>
#include <random>
#include <string>
#include <vector>

using namespace TangoUcx;

namespace
{
PartDescription mask(std::vector<std::uint64_t> shape = {4, 4})
{
    return {"mask", Element::U8, std::move(shape), 0};
}
PartDescription results(std::uint64_t max_bytes = 64)
{
    return {"results", Element::Bytes, {}, max_bytes};
}
Description with_parts(std::vector<PartDescription> parts)
{
    auto description = test::small_description();
    description.parts = std::move(parts);
    return description;
}
std::vector<std::byte> bytes_of(std::size_t n, std::uint8_t value)
{
    return std::vector<std::byte>(n, std::byte{value});
}
} // namespace

TEST_CASE("a description's parts are named once each, at most 16, and each an array or bytes up to "
          "a maximum")
{
    Publisher publisher(test::small_limits());
    auto refused = [&](std::vector<PartDescription> parts)
    {
        CHECK_THROWS_AS(publisher.begin(with_parts(std::move(parts)), test::deadline()),
                        std::invalid_argument);
    };
    refused({mask(), mask()});
    refused({{"", Element::U8, {4}, 0}});
    refused({{std::string(65, 'a'), Element::U8, {4}, 0}});
    refused({{"a mask", Element::U8, {4}, 0}});
    refused({{"mask", Element::U8, {}, 0}});
    refused({{"mask", Element::U8, {4}, 16}});
    refused({{"mask", Element::U8, {4, 0}, 0}});
    refused({{"mask", Element::U8, {1, 1, 1, 1, 1, 1, 1, 1, 1}, 0}});
    std::vector<PartDescription> seventeen;
    for(int i = 0; i < 17; ++i)
        seventeen.push_back({"p" + std::to_string(i), Element::U8, {1}, 0});
    refused(seventeen);
    seventeen.pop_back();
    publisher.begin(with_parts(seventeen), test::deadline());
    publisher.begin(with_parts({{std::string(64, 'a'), Element::F32, {2, 3}, 0}, results()}),
                    test::deadline());
    CHECK(publisher.description().parts.size() == 2);
}

TEST_CASE("each part counts twice against the publisher's budget, and a description whose parts "
          "do not fit is refused")
{
    auto limits = test::small_limits();
    Publisher publisher(limits);
    CHECK_THROWS_AS(publisher.begin(with_parts({mask({limits.budget / 2})}), test::deadline()),
                    std::invalid_argument);
    publisher.begin(with_parts({mask({limits.budget / 8})}), test::deadline());
}

TEST_CASE("write_part takes all of an array part's bytes, and up to the maximum of a part of bytes")
{
    Publisher publisher(with_parts({mask(), results()}), test::small_limits());
    CHECK_THROWS_AS(publisher.write_part("mask", bytes_of(15, 1)), std::invalid_argument);
    CHECK_THROWS_AS(publisher.write_part("mask", bytes_of(17, 1)), std::invalid_argument);
    CHECK_THROWS_AS(publisher.write_part("results", bytes_of(65, 1)), std::invalid_argument);
    CHECK_THROWS_AS(publisher.write_part("other", bytes_of(1, 1)), std::invalid_argument);
    publisher.write_part("mask", bytes_of(16, 1));
    publisher.write_part("results", {});
    publisher.write_part("results", bytes_of(64, 2));
}

TEST_CASE("ucx_start refuses while a declared part was never written, and a part declared the same "
          "way outlives begin")
{
    Publisher publisher(with_parts({mask(), results()}), test::small_limits());
    publisher.write_part("mask", bytes_of(16, 1));
    CHECK_THROWS_AS(publisher.ucx_start(), std::logic_error);
    CHECK_THROWS_AS(publisher.ucx_start(0, test::deadline()), std::logic_error);
    publisher.write_part("results", bytes_of(3, 2));
    CHECK(publisher.ucx_start(0, test::deadline()));
    publisher.finish();

    // The mask is declared again the same way, and results with another maximum: only the mask
    // was written.
    publisher.begin(with_parts({results(32), mask()}), test::deadline());
    CHECK_THROWS_AS(publisher.ucx_start(), std::logic_error);
    publisher.write_part("results", bytes_of(32, 3));
    publisher.ucx_start();
    publisher.finish();

    publisher.begin(with_parts({mask({2, 8})}), test::deadline());
    CHECK_THROWS_AS(publisher.ucx_start(), std::logic_error);
    publisher.begin(test::small_description(), test::deadline());
    publisher.ucx_start();
}

namespace
{
// Publishes a frame whose bytes all hold `value`, which the test writes to the mask before it.
void publish_value(Publisher &publisher, std::uint8_t value)
{
    auto slot = publisher.acquire(test::deadline());
    REQUIRE(slot);
    std::memset(slot->payload().data(), value, slot->payload().size());
    std::move(*slot).publish();
}
// Each frame read: its first byte, and the mask's first byte as the frame names it.
struct Seen
{
    std::uint8_t frame, mask;
    std::uint64_t revision;
};
std::vector<Seen> read_all(Subscription &subscription)
{
    std::vector<Seen> seen;
    for(auto until = test::deadline(std::chrono::seconds(20));
        !subscription.outcome() && std::chrono::steady_clock::now() < until;)
        if(auto batch = subscription.read(test::deadline(std::chrono::seconds(1))))
            for(std::size_t i = 0; i < batch->frames(); ++i)
            {
                auto mask = batch->part("mask", i);
                REQUIRE(mask.size() == 16);
                REQUIRE(std::ranges::all_of(mask, [&](std::byte b) { return b == mask[0]; }));
                seen.push_back({std::to_integer<std::uint8_t>(batch->payload(i)[0]),
                                std::to_integer<std::uint8_t>(mask[0]),
                                batch->part_revision("mask", i)});
            }
    return seen;
}
} // namespace

TEST_CASE("a session gets each part before the first frame that names it, and a frame names the "
          "revision written before it was published")
{
    auto description = with_parts({mask(), results()});
    Publisher publisher(description, test::small_limits());
    publisher.write_part("mask", bytes_of(16, 1));
    publisher.write_part("results", bytes_of(5, 9));
    auto stream = nlohmann::json::parse(testing::ucx_stream(publisher));
    CHECK(stream.at("publisher_id").get<std::uint64_t>() != 0);
    CHECK(stream.at("parts").size() == 2);
    CHECK(stream.at("parts")[0].at("revision") == 1);
    CHECK(stream.at("parts")[1].at("max_bytes") == 64);
    auto subscription = testing::subscribe(publisher, test::small_options());
    CHECK(subscription.description().parts.size() == 2);
    publisher.ucx_start();
    publish_value(publisher, 1);
    publisher.write_part("mask", bytes_of(16, 2));
    publish_value(publisher, 2);
    publish_value(publisher, 2);
    publisher.write_part("results", bytes_of(64, 7));
    // Results written after the last frame: no frame names them, so they wait for the end.
    CHECK_THROWS_AS(subscription.part("results"), std::logic_error);
    publisher.finish();

    auto seen = read_all(subscription);
    REQUIRE(seen.size() == 3);
    for(const auto &frame : seen)
        CHECK(frame.frame == frame.mask);
    CHECK(seen[0].revision == 1);
    CHECK(seen[1].revision == 3);
    CHECK(subscription.outcome() == Outcome::End);
    CHECK(subscription.part("results").size() == 64);
    CHECK(subscription.part("results")[63] == std::byte{7});
    CHECK(subscription.part_revision("results") == 4);
    CHECK(subscription.part("mask")[0] == std::byte{2});
    CHECK_THROWS_AS(subscription.part("flat"), std::invalid_argument);
}

TEST_CASE("a subscription's parts after the end are the newest only when its session received End")
{
    auto finish = GENERATE(Outcome::Cancelled, Outcome::Failed);
    CAPTURE(int(finish));
    Publisher publisher(with_parts({mask()}), test::small_limits());
    publisher.write_part("mask", bytes_of(16, 1));
    auto subscription = testing::subscribe(publisher, test::small_options());
    publisher.ucx_start();
    publish_value(publisher, 1);
    publisher.write_part("mask", bytes_of(16, 2));
    publisher.finish(finish);
    read_all(subscription);
    REQUIRE(subscription.outcome() == finish);
    if(finish == Outcome::Cancelled) // a device that stopped early still sends the newest first
        CHECK(subscription.part("mask")[0] == std::byte{2});
    else
        CHECK_THROWS_AS(subscription.part("mask"), std::logic_error);

    // A subscription closed before its series ended never has them.
    publisher.begin(with_parts({mask()}), test::deadline());
    auto closed = testing::subscribe(publisher, test::small_options(Delivery::Latest));
    closed.close(test::deadline());
    CHECK_THROWS_AS(closed.part("mask"), std::logic_error);
}

TEST_CASE("a batch's parts stay with it and with its copy, and an undeclared name is refused")
{
    Publisher publisher(with_parts({mask()}), test::small_limits());
    publisher.write_part("mask", bytes_of(16, 4));
    auto subscription = testing::subscribe(publisher, test::small_options());
    publisher.ucx_start();
    publish_value(publisher, 4);
    auto batch = subscription.read(test::deadline());
    REQUIRE(batch);
    CHECK_THROWS_AS(batch->part("other", 0), std::invalid_argument);
    CHECK_THROWS_AS(batch->part("mask", 1), std::out_of_range);
    publisher.write_part("mask", bytes_of(16, 5));
    publish_value(publisher, 5);
    auto copy = batch->copy();
    batch.reset();
    auto next = subscription.read(test::deadline());
    REQUIRE(next);
    CHECK(next->part("mask", 0)[0] == std::byte{5});
    CHECK(copy.part("mask", 0)[0] == std::byte{4});
    CHECK(copy.part_revision("mask", 0) == 1);

    // A stream without parts has none to give.
    Publisher plain(test::small_description(), test::small_limits());
    auto plain_subscription = testing::subscribe(plain, test::small_options());
    test::publish_one(plain);
    auto plain_batch = plain_subscription.read(test::deadline());
    REQUIRE(plain_batch);
    CHECK_THROWS_AS(plain_batch->part("mask", 0), std::invalid_argument);
}

TEST_CASE("each part counts twice against the subscriber's budget, and an Open that cannot hold "
          "them is refused before it is sent")
{
    auto limits = test::small_limits();
    limits.budget = 64ull << 20;
    Publisher publisher(with_parts({mask({4ull << 20})}), limits);
    publisher.write_part("mask", bytes_of(4ull << 20, 1));
    auto options = test::small_options();
    options.budget = 8ull << 20;
    CHECK_THROWS_AS(testing::subscribe(publisher, options), std::invalid_argument);
    options.budget = 16ull << 20;
    auto subscription = testing::subscribe(publisher, options);
    publisher.ucx_start();
    publish_value(publisher, 1);
    auto batch = subscription.read(test::deadline());
    REQUIRE(batch);
    CHECK(batch->part("mask", 0).size() == 4ull << 20);
}

TEST_CASE("under random writes, every, latest and pull sessions, late joiners among them, read "
          "with each frame the mask written before it")
{
    auto seed = std::random_device{}();
    CAPTURE(seed);
    std::mt19937 random(seed);
    Publisher publisher(with_parts({mask()}), test::small_limits(6));
    std::uint8_t value = 1;
    publisher.write_part("mask", bytes_of(16, value));
    std::vector<Subscription> early;
    early.push_back(testing::subscribe(publisher, test::small_options()));
    early.push_back(testing::subscribe(publisher, test::small_options(Delivery::Pull, 2)));
    early.push_back(testing::subscribe(publisher, test::small_options(Delivery::Pull, 2)));
    publisher.ucx_start();
    std::vector<Subscription> late;
    for(int frame = 0; frame < 400; ++frame)
    {
        if(random() % 8 == 0)
            publisher.write_part("mask", bytes_of(16, ++value));
        if(frame == 100)
            late.push_back(testing::subscribe(publisher, test::small_options(Delivery::Latest)));
        if(frame == 200)
            late.push_back(testing::subscribe(publisher, test::small_options(Delivery::Pull, 2)));
        publish_value(publisher, value);
        if(random() % 16 == 0)
            for(auto &subscription : late)
                if(auto batch = subscription.read(test::deadline(std::chrono::seconds(0))))
                    for(std::size_t i = 0; i < batch->frames(); ++i)
                        CHECK(batch->payload(i)[0] == batch->part("mask", i)[0]);
    }
    publisher.finish();
    std::size_t every = 0, pulled = 0;
    for(auto *group : {&early, &late})
        for(auto &subscription : *group)
        {
            auto seen = read_all(subscription);
            for(const auto &frame : seen)
                CHECK(frame.frame == frame.mask);
            CHECK(subscription.part("mask")[0] == std::byte{value}); // the newest, before End
            if(&subscription == &early[0])
                every = seen.size();
            else if(group == &early || &subscription == &late[1])
                pulled += seen.size();
        }
    CHECK(every == 400);
    CHECK(pulled > 0);
}

namespace
{
// The parts sent to each session of the active series, as UcxSessions counts them.
std::vector<std::uint64_t> parts_sent(const Publisher &publisher)
{
    std::vector<std::uint64_t> sent;
    auto sessions = nlohmann::json::parse(testing::ucx_sessions(publisher));
    for(const auto &row : sessions.at("sessions"))
        if(row.at("state").get<std::string>() == "ready")
            sent.push_back(row.at("parts").get<std::uint64_t>());
    return sent;
}
} // namespace

TEST_CASE("a following subscription carries its parts across next, and is sent only what the "
          "device wrote since")
{
    auto delivery = GENERATE(Delivery::Every, Delivery::Latest);
    CAPTURE(int(delivery));
    Publisher publisher(with_parts({mask(), results()}), test::small_limits());
    publisher.write_part("mask", bytes_of(16, 1));
    publisher.write_part("results", bytes_of(1, 1));
    auto options = test::small_options(delivery);
    options.follow = true;
    // Each part is sent once a session opens, ahead of the frames.
    auto subscription = testing::subscribe(publisher, options);
    CHECK(test::eventually([&] { return parts_sent(publisher) == std::vector<std::uint64_t>{2}; }));
    publisher.ucx_start();
    publish_value(publisher, 1);
    publisher.finish();
    CHECK(read_all(subscription).size() == 1);

    // The next series keeps the mask and writes new results: only those are sent.
    publisher.begin(with_parts({mask(), results()}), test::deadline());
    publisher.write_part("results", bytes_of(2, 2));
    if(delivery == Delivery::Every)
        REQUIRE(publisher.ucx_start(1, test::deadline()));
    REQUIRE(subscription.next(test::deadline()));
    CHECK(test::eventually([&] { return parts_sent(publisher) == std::vector<std::uint64_t>{1}; }));
    publisher.ucx_start();
    publish_value(publisher, 1);
    auto batch = subscription.read(test::deadline());
    REQUIRE(batch);
    CHECK(batch->part("mask", 0)[0] == std::byte{1});
    CHECK(batch->part_revision("mask", 0) == 1);
    CHECK(batch->part("results", 0).size() == 2);
    CHECK(parts_sent(publisher) == std::vector<std::uint64_t>{1});
    batch.reset();

    // A subscription that does not follow holds nothing, and is sent every part.
    auto fresh = testing::subscribe(publisher, test::small_options(Delivery::Latest));
    auto both = [&]
    {
        auto sent = parts_sent(publisher);
        std::ranges::sort(sent);
        return sent == std::vector<std::uint64_t>{1, 2};
    };
    CHECK(test::eventually(both));
    publish_value(publisher, 1);
    CHECK(fresh.read(test::deadline()));
}
