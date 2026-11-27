// SPDX-FileCopyrightText: 2026 Copyright contributors to the tango-ucx project
// SPDX-License-Identifier: LGPL-3.0-or-later
// Not a test: plays an EIGER2 16M stream through one publisher in this process, once with slots
// of the maximum and once with slots of each frame's size, and prints what the device and the
// writers saw. Run by hand:
//
//     playout_eiger [rate_hz=550] [seconds=6] [stall_ms=400] [writer_gbps=1.5] [copy=1]
//
// With copy=0 the device threads publish without writing the payload, and the writers check
// nothing: what is left is the transport's own cost.
//
// Four device threads take frames at the rate, as ZeroMQ would hand them over, and drop a frame
// when no slot comes within 10 ms. Three writers pull ranges of 16 frames into 256 MiB rings and
// hold each batch as long as writing it would take; the first stalls for stall_ms at 2 s.
#include "fixtures/pair.h"

#include <atomic>
#include <cmath>
#include <cstdio>
#include <cstdlib>
#include <mutex>
#include <random>
#include <vector>

using namespace TangoUcx;
using namespace std::chrono;
using namespace std::chrono_literals;

namespace
{
constexpr std::uint64_t k_max = 4148ull * 4362 * 2; // a 16-bit EIGER2 16M frame: 34.5 MiB
constexpr std::uint32_t k_producers = 4, k_writers = 3, k_range = 16;
constexpr auto k_patience = 10ms;
constexpr double k_stall_at = 2.0;

struct Config
{
    double rate = 550, seconds = 6, stall_ms = 400, writer_gbps = 1.5;
    bool copy = true;
};
// Compressed frames: about 4 MiB, most between 2 and 8 MiB, and one in a hundred bright and
// nearly as large as the raw frame.
std::uint64_t size_of(std::uint64_t i)
{
    std::mt19937_64 random(i * 0x9e3779b97f4a7c15ull + 1);
    if(random() % 100 == 0)
        return k_max - random() % (6ull << 20);
    std::lognormal_distribution<double> compressed(std::log(4.0 * (1 << 20)), 0.35);
    return std::clamp<std::uint64_t>(std::uint64_t(compressed(random)), 1ull << 20, k_max);
}
double since(steady_clock::time_point t0)
{
    return duration<double>(steady_clock::now() - t0).count();
}

struct Result
{
    std::uint64_t offered = 0, published = 0, dropped = 0, bytes = 0, corrupt = 0;
    double first_drop = -1, wall = 0;
    std::vector<double> waits_ms;
    std::uint64_t read[k_writers]{};
    std::uint64_t most_unread = 0; // published and not yet read by a writer
};

Result play(const Config &config, bool sized)
{
    Description description{Element::Bytes, {}, 8, "<u8"};
    description.max_payload_bytes = k_max;
    PublisherLimits limits;
    limits.budget = 1ull << 30;
    limits.max_sessions = 4;
    limits.allow_every = true;
    Publisher publisher(description, limits);

    std::vector<Subscription> writers;
    for(std::uint32_t w = 0; w < k_writers; ++w)
    {
        SubscriptionOptions o;
        o.budget = 256ull << 20;
        o.max_wait = 1ms;
        auto pending = transport::prepare(test::offer_of(publisher), false, o, k_range);
        auto reply = transport::handle(publisher, pending.open_message());
        writers.push_back(
            std::move(pending).start(reply, test::deadline(), test::closer_for(publisher)));
    }
    if(!publisher.ucx_start(k_writers, test::deadline()))
        throw std::runtime_error("the writers did not join");

    std::vector<std::byte> source(k_max); // what a ZeroMQ message would hold
    for(std::size_t b = 0; b < source.size(); ++b)
        source[b] = std::byte(b * 2654435761u >> 24);

    Result result;
    result.offered = std::uint64_t(config.rate * config.seconds);
    std::atomic<std::uint64_t> next{0}, published{0}, dropped{0}, bytes{0}, read_total{0};
    std::atomic<std::uint64_t> read[k_writers]{}, corrupt{0};
    std::atomic<double> first_drop{-1};
    std::mutex waits_lock;
    auto t0 = steady_clock::now() + 200ms;

    std::vector<std::jthread> devices;
    for(std::uint32_t p = 0; p < k_producers; ++p)
        devices.emplace_back(
            [&]
            {
                std::vector<double> waits;
                for(std::uint64_t i; (i = next++) < result.offered;)
                {
                    std::this_thread::sleep_until(t0 + duration<double>(i / config.rate));
                    auto n = size_of(i);
                    auto asked = steady_clock::now();
                    auto slot = sized ? publisher.acquire(asked + k_patience, n)
                                      : publisher.acquire(asked + k_patience);
                    waits.push_back(
                        duration<double, std::milli>(steady_clock::now() - asked).count());
                    if(!slot)
                    {
                        if(dropped++ == 0)
                            first_drop = since(t0);
                        continue;
                    }
                    if(config.copy)
                        std::memcpy(slot->payload().data(), source.data(), n);
                    std::memcpy(slot->fields().data(), &i, sizeof(i));
                    std::move(*slot).publish_bytes(n);
                    ++published;
                    bytes += n;
                }
                std::lock_guard lock(waits_lock);
                result.waits_ms.insert(result.waits_ms.end(), waits.begin(), waits.end());
            });

    std::vector<std::jthread> writing;
    for(std::uint32_t w = 0; w < k_writers; ++w)
        writing.emplace_back(
            [&, w]
            {
                auto &sub = writers[w];
                while(!sub.outcome())
                {
                    auto batch = sub.read(steady_clock::now() + 50ms);
                    if(!batch)
                        continue;
                    std::uint64_t batch_bytes = 0;
                    for(std::size_t f = 0; f < batch->frames(); ++f)
                    {
                        auto frame = batch->payload(f);
                        batch_bytes += frame.size();
                        auto edge = std::min<std::size_t>(frame.size(), 4096);
                        if(config.copy && std::memcmp(frame.data(), source.data(), edge) ||
                           config.copy && std::memcmp(frame.data() + frame.size() - edge,
                                                      source.data() + frame.size() - edge, edge))
                            ++corrupt;
                    }
                    std::this_thread::sleep_for(
                        duration<double>(batch_bytes / (config.writer_gbps * 1e9)));
                    if(w == 0 && since(t0) >= k_stall_at && since(t0) < k_stall_at + 0.1)
                        std::this_thread::sleep_until(
                            t0 + duration<double>(k_stall_at + config.stall_ms / 1000));
                    read[w] += batch->frames();
                    read_total += batch->frames();
                }
            });

    std::jthread sampler(
        [&](std::stop_token stop)
        {
            while(!stop.stop_requested())
            {
                auto unread = published.load() - std::min(published.load(), read_total.load());
                result.most_unread = std::max(result.most_unread, unread);
                std::this_thread::sleep_for(1ms);
            }
        });

    devices.clear();
    result.wall = since(t0);
    publisher.finish();
    writing.clear();
    sampler.request_stop();
    sampler.join();
    result.published = published;
    result.dropped = dropped;
    result.bytes = bytes;
    result.first_drop = first_drop;
    result.corrupt = corrupt;
    for(std::uint32_t w = 0; w < k_writers; ++w)
        result.read[w] = read[w];
    return result;
}

void print(const char *name, const Config &config, Result r)
{
    std::sort(r.waits_ms.begin(), r.waits_ms.end());
    auto at = [&](double q)
    { return r.waits_ms.empty() ? 0.0 : r.waits_ms[std::size_t(q * (r.waits_ms.size() - 1))]; };
    std::printf("%s\n", name);
    std::printf("  offered %llu, published %llu, dropped %llu", (unsigned long long)r.offered,
                (unsigned long long)r.published, (unsigned long long)r.dropped);
    if(r.first_drop >= 0)
        std::printf(" (first %.0f ms after the stall began)", (r.first_drop - k_stall_at) * 1000);
    std::printf("\n  %.0f Hz, %.2f GB/s over %.1f s\n", r.published / r.wall,
                r.bytes / r.wall / 1e9, r.wall);
    std::printf("  acquire waits: median %.3f ms, p99 %.3f ms, max %.2f ms\n", at(0.5), at(0.99),
                at(1.0));
    std::printf("  most frames published and not yet read: %llu\n",
                (unsigned long long)r.most_unread);
    std::printf("  writers read %llu / %llu / %llu; corrupt %llu\n", (unsigned long long)r.read[0],
                (unsigned long long)r.read[1], (unsigned long long)r.read[2],
                (unsigned long long)r.corrupt);
    (void)config;
}
} // namespace

int main(int argc, char **argv)
{
    Config config;
    if(argc > 1)
        config.rate = std::atof(argv[1]);
    if(argc > 2)
        config.seconds = std::atof(argv[2]);
    if(argc > 3)
        config.stall_ms = std::atof(argv[3]);
    if(argc > 4)
        config.writer_gbps = std::atof(argv[4]);
    if(argc > 5)
        config.copy = std::atoi(argv[5]) != 0;
    double mean = 0;
    for(std::uint64_t i = 0; i < 100000; ++i)
        mean += double(size_of(i)) / 100000;
    std::printf("EIGER2 16M: %.0f Hz for %.0f s, frames of %.2f MiB on average and at most %.2f "
                "MiB, a %.0f ms stall of writer 0 at %.0f s, writers at %.1f GB/s each\n\n",
                config.rate, config.seconds, mean / (1 << 20), double(k_max) / (1 << 20),
                config.stall_ms, k_stall_at, config.writer_gbps);
    print("slots of the maximum: acquire(deadline)", config, play(config, false));
    print("slots of each frame's size: acquire(deadline, bytes)", config, play(config, true));
}
