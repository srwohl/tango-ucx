// SPDX-FileCopyrightText: 2026 Copyright contributors to the tango-ucx project
// SPDX-License-Identifier: LGPL-3.0-or-later
#include "fixtures/pair.h"
#include <catch2/catch_test_macros.hpp>
#include <catch2/generators/catch_generators.hpp>
#include <tango-ucx/testing.h>

#include <nlohmann/json.hpp>

#include <poll.h>

#include <fstream>
#include <future>
#include <string>
#include <thread>

using namespace TangoUcx;

namespace
{
// Reads until the subscription reports its outcome; the frame indices it received.
std::vector<std::uint64_t> read_to_outcome(Subscription &sub, std::optional<Outcome> &outcome)
{
    std::vector<std::uint64_t> indices;
    for(auto until = test::deadline(); std::chrono::steady_clock::now() < until;)
    {
        if(auto batch = sub.read(test::deadline(std::chrono::seconds(1))))
            for(std::size_t i = 0; i < batch->frames(); ++i)
                indices.push_back(batch->index(i));
        else if((outcome = sub.outcome()))
            break;
    }
    return indices;
}
std::uint64_t instance_id(const Publisher &publisher)
{
    return nlohmann::json::parse(testing::ucx_stream(publisher)).at("instance_id");
}
Subscription every(Publisher &publisher)
{
    return testing::subscribe(publisher, test::small_options());
}
bool readable(int fd)
{
    pollfd p{fd, POLLIN, 0};
    return ::poll(&p, 1, 0) == 1;
}
std::size_t shared_memory_mappings()
{
    std::ifstream maps("/proc/self/maps");
    std::size_t count = 0;
    for(std::string line; std::getline(maps, line);)
        count += line.find("/SYSV") != line.npos || line.find("/dev/shm/") != line.npos;
    return count;
}
} // namespace

TEST_CASE("a publisher made with limits only has no instance until begin")
{
    Publisher publisher(test::small_limits());
    CHECK_FALSE(publisher.acquire(test::deadline(std::chrono::seconds(0))));
    CHECK_THROWS_AS(publisher.description(), std::logic_error);
    CHECK_THROWS_AS(testing::ucx_stream(publisher), std::runtime_error);
    CHECK(publisher.health().frames == 0);
    publisher.begin(test::small_description(), test::deadline());
    CHECK(publisher.description().shape == test::small_description().shape);
    auto subscription = every(publisher);
    test::publish_one(publisher, std::byte{0x11});
    auto batch = subscription.read(test::deadline());
    REQUIRE(batch);
    CHECK(batch->index(0) == 0);
    batch.reset();
    subscription.close(test::deadline());
}

TEST_CASE("begin makes a new instance: a new instance ID, frame indices from 0, and an end for the "
          "earlier instance's sessions with the outcome its device stated")
{
    Publisher publisher(test::small_description(), test::small_limits(3));
    auto first_id = instance_id(publisher);
    auto earlier = every(publisher);
    // Prepared against the first instance and sent after the second has begun.
    auto stale = testing::prepare(testing::ucx_stream(publisher), test::small_options());
    for(int i = 0; i < 3; ++i)
        test::publish_one(publisher);

    // The earlier subscriber has read none of them yet: begin still lets it receive all three.
    publisher.begin(test::small_description(), test::deadline());
    CHECK(instance_id(publisher) != first_id);
    CHECK(publisher.health().frames == 0);
    CHECK_FALSE(publisher.health().started);
    CHECK(nlohmann::json::parse(testing::command(publisher, stale.open_message())).at("status") ==
          "instance_id");

    std::optional<Outcome> outcome;
    CHECK(read_to_outcome(earlier, outcome) == std::vector<std::uint64_t>{0, 1, 2});
    CHECK(outcome == Outcome::Cancelled); // a begin that finds the instance unfinished cancels it

    // A run its device finishes after the last frame ends End.
    auto later = every(publisher);
    test::publish_one(publisher);
    test::publish_one(publisher);
    publisher.finish();
    CHECK(read_to_outcome(later, outcome) == std::vector<std::uint64_t>{0, 1});
    CHECK(outcome == Outcome::End);

    // A run its device stops early is cancelled, and the first finish wins.
    publisher.begin(test::small_description(), test::deadline());
    auto stopped = every(publisher);
    test::publish_one(publisher);
    publisher.finish(Outcome::Cancelled);
    publisher.finish();
    CHECK(read_to_outcome(stopped, outcome) == std::vector<std::uint64_t>{0});
    CHECK(outcome == Outcome::Cancelled);
}

TEST_CASE("a following subscription moves to the next series with next, for each delivery, and "
          "its fd stays the same")
{
    auto delivery = GENERATE(Delivery::Every, Delivery::Latest, Delivery::Pull);
    INFO("delivery " << int(delivery));
    Publisher publisher(test::small_description(), test::small_limits(2));
    auto options = test::small_options(delivery, delivery == Delivery::Pull ? 8 : 0);
    options.follow = true;
    auto sub = testing::subscribe(publisher, options);
    int fd = sub.fd();
    CHECK(sub.instance_number() == 1);
    CHECK_FALSE(sub.next(test::deadline(std::chrono::seconds(0)))); // this series runs
    test::publish_one(publisher, std::byte{1});
    publisher.finish();
    std::optional<Outcome> outcome;
    CHECK(read_to_outcome(sub, outcome) == std::vector<std::uint64_t>{0});
    CHECK(outcome == Outcome::End);
    CHECK(readable(fd));

    publisher.begin(test::small_description(), test::deadline());
    REQUIRE(sub.next(test::deadline()));
    CHECK(sub.fd() == fd);
    CHECK(sub.instance_id() == instance_id(publisher));
    CHECK(sub.instance_number() == 2);
    CHECK_FALSE(sub.outcome());
    CHECK_FALSE(readable(fd));
    test::publish_one(publisher, std::byte{2});
    CHECK(test::eventually([&] { return readable(fd); }));
    auto batch = sub.read(test::deadline());
    REQUIRE(batch);
    CHECK(batch->index(0) == 0);
    CHECK(std::to_integer<int>(batch->payload(0)[0]) == 2);
}

TEST_CASE("an every subscription's fd is not readable after a next that waited for the series "
          "joined ahead")
{
    Publisher publisher(test::small_description(), test::small_limits(2));
    auto options = test::small_options();
    options.follow = true;
    auto sub = testing::subscribe(publisher, options);
    int fd = sub.fd();
    for(int series = 2; series <= 20; ++series)
    {
        publisher.finish();
        std::optional<Outcome> outcome;
        CHECK(read_to_outcome(sub, outcome).empty());
        auto moved = std::async(std::launch::async, [&] { return sub.next(test::deadline()); });
        publisher.begin(test::small_description(), test::deadline());
        REQUIRE(moved.get());
        CHECK(sub.instance_number() == std::uint64_t(series));
        CHECK_FALSE(readable(fd)); // nothing waits: no batch, no End, no series ahead
    }
}

TEST_CASE("a following puller whose next finds the session table full joins the series once a "
          "row is free")
{
    Publisher publisher(test::small_description(), test::small_limits(1));
    auto options = test::small_options(Delivery::Pull, 8);
    options.follow = true;
    auto sub = testing::subscribe(publisher, options);
    publisher.finish();
    std::optional<Outcome> outcome;
    CHECK(read_to_outcome(sub, outcome).empty());
    publisher.begin(test::small_description(), test::deadline());
    auto holder = testing::subscribe(publisher, test::small_options(Delivery::Latest, 0));
    auto freed = std::async(std::launch::async,
                            [&]
                            {
                                std::this_thread::sleep_for(std::chrono::milliseconds(100));
                                holder.close(test::deadline());
                            });
    REQUIRE(sub.next(test::deadline())); // refused NoSession at first, then joined
    CHECK(sub.instance_number() == 2);
    CHECK(sub.instance_id() == instance_id(publisher));
    freed.get();
}

TEST_CASE("closed sessions keep none of their peers' shared memory mapped across instances")
{
    Publisher publisher(test::small_limits());
    auto run = [&]
    {
        publisher.begin(test::small_description(), test::deadline());
        auto subscription = every(publisher);
        test::publish_one(publisher);
        test::publish_one(publisher);
        publisher.finish();
        std::optional<Outcome> outcome;
        CHECK(read_to_outcome(subscription, outcome).size() == 2);
        subscription.close(test::deadline());
    };
    run();
    auto mapped = shared_memory_mappings();
    for(int i = 0; i < 10; ++i)
        run();
    CHECK(test::eventually([&] { return shared_memory_mappings() <= mapped; },
                           std::chrono::seconds(2)));
}

TEST_CASE("a refused description leaves the active instance as it was")
{
    Publisher publisher(test::small_description(), test::small_limits());
    auto id = instance_id(publisher);
    CHECK_THROWS_AS(publisher.begin({Element::U8, {}, 0, {}}, test::deadline()),
                    std::invalid_argument);
    auto text = test::small_description();
    text.application_text = std::string(4096, 'x');
    CHECK_THROWS_AS(publisher.begin(text, test::deadline()), std::invalid_argument);
    CHECK(instance_id(publisher) == id);
    auto subscription = every(publisher);
    test::publish_one(publisher);
    CHECK(subscription.read(test::deadline()));
    subscription.close(test::deadline());
}

TEST_CASE("begin waits for a slot the device still holds, and returns once it is cancelled")
{
    Publisher publisher(test::small_description(), test::small_limits());
    publisher.ucx_start();
    auto slot = publisher.acquire(test::deadline());
    REQUIRE(slot);
    auto started = std::chrono::steady_clock::now();
    auto begun = std::async(std::launch::async,
                            [&] { publisher.begin(test::small_description(), test::deadline()); });
    CHECK(begun.wait_for(std::chrono::milliseconds(200)) == std::future_status::timeout);
    slot.reset(); // cancelled
    begun.get();
    CHECK(std::chrono::steady_clock::now() - started < std::chrono::seconds(1));
    CHECK_FALSE(publisher.health().started);
}
