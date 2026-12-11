// SPDX-FileCopyrightText: 2026 Copyright contributors to the tango-ucx project
// SPDX-License-Identifier: LGPL-3.0-or-later
// Not a test: ingests one EIGER2 Stream V2 series from a detector or the simulator into an opaque
// stream in this process, and checks what its subscribers receive. Run by hand, then arm,
// trigger and disarm the detector:
//
//     ingest_eiger [key=value ...]
//
// Keys and defaults: endpoint=tcp://127.0.0.1:31001 stall=writer verify=full pullers=3 writers=3
// budget_mib=1024 ring_mib=160 latest_mib=112 range=16 max_bytes=36186752 rcvhwm=16 stall_ms=0
// stall_at=1000 timeout_s=10 wait_s=300 max_images=1000000
//
// The ring defaults keep what is registered under a 2 GB RLIMIT_MEMLOCK. A latest ring must hold
// three frames of the maximum.
//
// Each ZeroMQ puller publishes the image messages it receives, whole, in image_id order: it waits
// for its turn before it claims. An image_id that does not arrive within timeout_s is an alarm and
// fails the series. Writers pull ranges of `range` frames. Writer 0, or with stall=every the every
// session, holds its first batch at or past image_id stall_at for stall_ms: a puller that holds
// its batch is passed over for new ranges, while the every session holds the stream. One every
// session checks order, one latest session counts skips, and all check each frame against what
// the puller took of the ZeroMQ message: with verify=full a hash of it all; with verify=sample its
// first and last 4 KiB, and all of every 64th image_id; with verify=off only its length.
#include "fixtures/stream_v2.h"

#include <tango-ucx/testing.h>
#include <zmq.hpp>

#include <algorithm>
#include <atomic>
#include <bit>
#include <condition_variable>
#include <cstdio>
#include <cstdlib>
#include <ctime>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <span>
#include <string>
#include <thread>
#include <vector>

using namespace TangoUcx;
using namespace std::chrono;
using namespace std::chrono_literals;

namespace
{
struct Config
{
    std::string endpoint = "tcp://127.0.0.1:31001", stall = "writer", verify = "full";
    std::uint64_t pullers = 3, writers = 3, budget_mib = 1024, ring_mib = 160, latest_mib = 112,
                  range = 16, max_bytes = 4148ull * 4362 * 2, rcvhwm = 16, stall_ms = 0,
                  stall_at = 1000, timeout_s = 10, wait_s = 300, max_images = 1'000'000;
};

Config parse_args(int argc, char **argv)
{
    Config c;
    std::map<std::string, std::uint64_t *> numbers{
        {"pullers", &c.pullers},      {"writers", &c.writers},       {"budget_mib", &c.budget_mib},
        {"ring_mib", &c.ring_mib},    {"latest_mib", &c.latest_mib}, {"range", &c.range},
        {"max_bytes", &c.max_bytes},  {"rcvhwm", &c.rcvhwm},         {"stall_ms", &c.stall_ms},
        {"stall_at", &c.stall_at},    {"timeout_s", &c.timeout_s},   {"wait_s", &c.wait_s},
        {"max_images", &c.max_images}};
    for(int i = 1; i < argc; ++i)
    {
        std::string arg = argv[i];
        auto eq = arg.find('=');
        auto key = arg.substr(0, eq);
        if(eq == std::string::npos)
            throw std::invalid_argument("expected key=value, got " + arg);
        if(key == "endpoint")
            c.endpoint = arg.substr(eq + 1);
        else if(key == "stall")
            c.stall = arg.substr(eq + 1);
        else if(key == "verify")
            c.verify = arg.substr(eq + 1);
        else if(auto it = numbers.find(key); it != numbers.end())
            *it->second = std::stoull(arg.substr(eq + 1));
        else
            throw std::invalid_argument("unknown key " + key);
    }
    return c;
}

using Cbor = test::stream_v2::Reader;
using test::stream_v2::Header;

std::uint64_t hash_of(std::span<const std::byte> bytes)
{
    constexpr std::uint64_t k1 = 0x9e3779b185ebca87ull, k2 = 0xc2b2ae3d27d4eb4full;
    std::uint64_t a = k1, b = k2, c = ~k1, d = ~k2;
    auto *p = bytes.data();
    auto word = [p](std::size_t at)
    {
        std::uint64_t w;
        std::memcpy(&w, p + at, 8);
        return w;
    };
    std::size_t n = bytes.size(), i = 0;
    for(; i + 32 <= n; i += 32)
    {
        a = std::rotl(a + word(i) * k2, 31) * k1;
        b = std::rotl(b + word(i + 8) * k2, 31) * k1;
        c = std::rotl(c + word(i + 16) * k2, 31) * k1;
        d = std::rotl(d + word(i + 24) * k2, 31) * k1;
    }
    std::uint64_t h = n * k1;
    for(auto lane : {a, b, c, d})
        h = std::rotl(h ^ lane, 27) * k1 + k2;
    for(; i < n; ++i)
        h = (h ^ std::to_integer<std::uint8_t>(p[i])) * k1;
    return h ^ h >> 29;
}
std::uint64_t edges_of(std::span<const std::byte> bytes)
{
    auto edge = std::min<std::size_t>(bytes.size(), 4096);
    return hash_of(bytes.first(edge)) ^ std::rotl(hash_of(bytes.last(edge)), 1);
}
double hash_gbps()
{
    std::vector<std::byte> buffer(16 << 20);
    for(std::size_t i = 0; i < buffer.size(); ++i)
        buffer[i] = std::byte(i * 2654435761u >> 13);
    std::uint64_t sink = 0;
    auto t0 = steady_clock::now();
    for(int r = 0; r < 20; ++r)
        sink += hash_of(buffer);
    double s = duration<double>(steady_clock::now() - t0).count();
    return sink == 1 ? 0 : 20.0 * buffer.size() / s / 1e9;
}
double cpu_seconds()
{
    timespec t{};
    clock_gettime(CLOCK_PROCESS_CPUTIME_ID, &t);
    return double(t.tv_sec) + t.tv_nsec / 1e9;
}

double ms(steady_clock::duration d)
{
    return duration<double, std::milli>(d).count();
}

struct Waits
{
    std::mutex lock;
    std::vector<double> ms;
    void add(const std::vector<double> &more)
    {
        std::lock_guard l(lock);
        ms.insert(ms.end(), more.begin(), more.end());
    }
    void print(const char *name)
    {
        std::sort(ms.begin(), ms.end());
        auto at = [&](double q) { return ms.empty() ? 0.0 : ms[std::size_t(q * (ms.size() - 1))]; };
        double total = 0;
        std::size_t over = 0;
        for(auto w : ms)
        {
            total += w;
            over += w > 1.0;
        }
        std::printf("  %s: median %.3f ms, p99 %.3f ms, max %.1f ms, total %.0f ms, %zu over "
                    "1 ms\n",
                    name, at(0.5), at(0.99), at(1.0), total, over);
    }
};

class Ingest
{
  public:
    explicit Ingest(const Config &config)
        : c_(config), hash_(config.max_images), edges_(config.max_images), size_(config.max_images),
          pulled_(config.max_images)
    {
    }

    int run()
    {
        Description description{Element::Bytes, {}, 8, "<u8"};
        description.max_payload_bytes = c_.max_bytes;
        PublisherLimits limits;
        limits.budget = c_.budget_mib << 20;
        limits.max_sessions = std::uint32_t(c_.writers + 2);
        limits.allow_every = true;
        Publisher publisher(description, limits);
        publisher_ = &publisher;

        std::vector<Subscription> writers;
        for(std::uint64_t w = 0; w < c_.writers; ++w)
            writers.push_back(open(publisher, true, c_.ring_mib, std::uint32_t(c_.range)));
        auto every = open(publisher, true, c_.ring_mib, 0);
        auto latest = open(publisher, false, c_.latest_mib, 0);
        if(!publisher.ucx_start(std::uint32_t(c_.writers + 1), steady_clock::now() + 5s))
            throw std::runtime_error("the writers did not join");

        std::vector<std::jthread> reading;
        for(std::uint64_t w = 0; w < c_.writers; ++w)
            reading.emplace_back([&, w] { write(writers[w], w); });
        reading.emplace_back([&] { check_every(every); });
        reading.emplace_back([&] { check_latest(latest); });

        zmq::context_t context(int(c_.pullers));
        std::vector<std::jthread> pulling;
        for(std::uint64_t p = 0; p < c_.pullers; ++p)
            pulling.emplace_back([&] { pull(context); });
        std::printf("ready: %llu pullers on %s, %llu writers; arm and trigger the detector\n",
                    (unsigned long long)c_.pullers, c_.endpoint.c_str(),
                    (unsigned long long)c_.writers);
        std::fflush(stdout);

        watch();
        if(first_arrival_)
        {
            series_cpu_ = cpu_seconds() - cpu_at_first_;
            series_wall_ = duration<double>(steady_clock::now() - *first_arrival_).count();
        }
        stop_ = true;
        turn_.notify_all();
        pulling.clear();
        auto claimed_at = last_claim_;
        publisher.finish();
        reading.clear();
        std::this_thread::sleep_for(1s); // Health is a sample, taken every 256 loop turns
        report(publisher.health(), claimed_at);
        return alarms_.empty() ? 0 : 1;
    }

  private:
    Subscription open(Publisher &publisher, bool every, std::uint64_t ring_mib, std::uint32_t range)
    {
        SubscriptionOptions o;
        o.budget = ring_mib << 20;
        o.max_wait = 1ms;
        auto delivery = range   ? testing::Delivery::Pull
                        : every ? testing::Delivery::Every
                                : testing::Delivery::Latest;
        return testing::subscribe(publisher, delivery, o, range);
    }

    void alarm(std::string what)
    {
        {
            std::lock_guard l(lock_);
            if(alarms_.size() < 20)
                alarms_.push_back(std::move(what));
            failed_ = true;
            stop_ = true;
        }
        turn_.notify_all();
        publisher_->finish();
    }

    void pull(zmq::context_t &context)
    {
        zmq::socket_t socket(context, zmq::socket_type::pull);
        socket.set(zmq::sockopt::rcvhwm, int(c_.rcvhwm));
        socket.set(zmq::sockopt::rcvtimeo, 100);
        socket.set(zmq::sockopt::linger, 0);
        socket.connect(c_.endpoint);
        std::vector<double> turns, acquires;
        while(!stop_)
        {
            zmq::message_t message;
            if(!socket.recv(message))
                continue;
            auto received = steady_clock::now();
            std::span bytes(static_cast<const std::byte *>(message.data()), message.size());
            Header h;
            try
            {
                h = Cbor(bytes).header();
            }
            catch(const std::exception &e)
            {
                alarm(std::string("a malformed message: ") + e.what());
                break;
            }
            if(!check_series(h))
                break;
            if(h.type == "start")
            {
                std::unique_lock l(lock_);
                images_ = h.number_of_images;
                l.unlock();
                if(!h.number_of_images)
                    alarm("a start message without number_of_images");
            }
            else if(h.type == "end")
                end_seen_ = true;
            else if(h.type == "image" && h.image_id)
            {
                if(!ingest(*h.image_id, bytes, received, h.start_ns, turns, acquires))
                    break;
                busy_ns_ += (steady_clock::now() - received).count();
            }
            else
            {
                alarm("a message of type '" + h.type + "'");
                break;
            }
        }
        turn_waits_.add(turns);
        acquire_waits_.add(acquires);
    }

    bool check_series(const Header &h)
    {
        std::unique_lock l(lock_);
        if(h.series_id && !series_)
            series_ = h.series_id;
        if(h.series_id && *series_ == *h.series_id)
            return true;
        auto what = h.series_id ? "a message of series " + std::to_string(*h.series_id) +
                                      " in series " + std::to_string(*series_)
                                : std::string("a message without series_id");
        l.unlock();
        alarm(what);
        return false;
    }

    bool ingest(std::uint64_t id, std::span<const std::byte> bytes, steady_clock::time_point at,
                std::optional<std::uint64_t> start_ns, std::vector<double> &turns,
                std::vector<double> &acquires)
    {
        if(id >= c_.max_images)
            return alarm("image_id " + std::to_string(id) + " past max_images"), false;
        if(bytes.size() > c_.max_bytes)
            return alarm("image_id " + std::to_string(id) + " of " + std::to_string(bytes.size()) +
                         " bytes, over max_bytes"),
                   false;
        if(hashed_in_full(id))
        {
            hash_[id] = hash_of(bytes);
            fully_hashed_bytes_ += bytes.size();
        }
        if(c_.verify == "sample")
            edges_[id] = edges_of(bytes);
        size_[id] = bytes.size();
        note_arrival(id, at, start_ns);
        auto hashed = steady_clock::now();
        hash_ns_ += (hashed - at).count();
        {
            std::unique_lock l(lock_);
            highest_seen_ = std::max(highest_seen_, id);
            if(images_ && id >= *images_)
            {
                l.unlock();
                return alarm("image_id " + std::to_string(id) + " past number_of_images"), false;
            }
            turn_.wait(l, [&] { return stop_ || next_ >= id; });
            if(stop_)
                return false;
            if(next_ > id)
            {
                l.unlock();
                return alarm("image_id " + std::to_string(id) + " again"), false;
            }
            claiming_ = true;
        }
        turns.push_back(ms(steady_clock::now() - hashed));
        auto asked = steady_clock::now();
        auto slot = publisher_->acquire(Deadline::max(), bytes.size());
        acquires.push_back(ms(steady_clock::now() - asked));
        {
            std::lock_guard l(lock_);
            claiming_ = false;
            ++next_;
            last_claim_ = steady_clock::now();
        }
        turn_.notify_all();
        if(!slot)
            return alarm("no slot for image_id " + std::to_string(id)), false;
        auto copied = steady_clock::now();
        std::memcpy(slot->payload().data(), bytes.data(), bytes.size());
        std::memcpy(slot->fields().data(), &id, sizeof(id));
        std::move(*slot).publish_bytes(bytes.size());
        copy_ns_ += (steady_clock::now() - copied).count();
        return true;
    }

    void note_arrival(std::uint64_t id, steady_clock::time_point at,
                      std::optional<std::uint64_t> start_ns)
    {
        std::lock_guard l(stats_lock_);
        if(!first_arrival_)
        {
            first_arrival_ = at;
            cpu_at_first_ = cpu_seconds();
        }
        if(start_ns)
        {
            auto late = ms(at - *first_arrival_) - double(*start_ns) / 1e6;
            least_late_ms_ = std::min(least_late_ms_, late);
            most_late_ms_ = std::max(most_late_ms_, late);
        }
        auto n = std::uint64_t(size_[id]);
        ++arrived_;
        bytes_ += n;
        min_size_ = std::min(min_size_, n);
        max_size_ = std::max(max_size_, n);
    }

    // Done once the end has come and every image_id the start announced is claimed.
    void watch()
    {
        auto began = steady_clock::now();
        std::uint64_t seen_next = ~0ull;
        auto since = steady_clock::now();
        for(;; std::this_thread::sleep_for(20ms))
        {
            std::unique_lock l(lock_);
            if(failed_)
                return;
            auto now = steady_clock::now();
            if(images_ && next_ == *images_ && end_seen_)
                return;
            if(!series_ && now - began > seconds(c_.wait_s))
            {
                l.unlock();
                return alarm("no series within wait_s");
            }
            if(next_ != seen_next || claiming_)
            {
                seen_next = next_;
                since = now;
                continue;
            }
            bool owed = highest_seen_ > next_ || (images_ && next_ < *images_ && end_seen_) ||
                        (images_ && next_ > *images_);
            if(end_seen_ && !images_)
                owed = true;
            if(owed && now - since > seconds(c_.timeout_s))
            {
                std::string what =
                    images_ && next_ >= *images_ ? "more images than number_of_images"
                    : !images_ ? "an end without a start"
                               : "image_id " + std::to_string(next_) + " missing after " +
                                     std::to_string(c_.timeout_s) + " s";
                l.unlock();
                return alarm(what);
            }
            if(images_ && next_ == *images_ && !end_seen_ && now - since > seconds(c_.timeout_s))
            {
                l.unlock();
                return alarm("no end message");
            }
        }
    }

    bool hashed_in_full(std::uint64_t id) const
    {
        return c_.verify == "full" || (c_.verify == "sample" && id % 64 == 0);
    }

    // Checks a frame against what its puller received; its image_id, or nothing when it fails.
    std::optional<std::uint64_t> check(const Batch &batch, std::size_t f, const char *who)
    {
        auto frame = batch.payload(f);
        std::optional<std::uint64_t> id;
        try
        {
            id = Cbor(frame).header().image_id;
        }
        catch(const std::exception &)
        {
        }
        auto fail = [&](std::string what)
        {
            alarm(std::string(who) + ", frame " + std::to_string(batch.index(f)) + ": " + what);
            return std::nullopt;
        };
        if(!id || *id >= c_.max_images)
            return fail("no image_id");
        if(frame.size() != size_[*id] ||
           (c_.verify == "sample" && edges_of(frame) != edges_[*id]) ||
           (hashed_in_full(*id) && hash_of(frame) != hash_[*id]))
            return fail("image_id " + std::to_string(*id) + " differs from what was received");
        checked_in_full_ += hashed_in_full(*id);
        if(batch.index(f) != *id)
            return fail("image_id " + std::to_string(*id) + " at another index");
        return id;
    }

    void write(Subscription &sub, std::uint64_t w)
    {
        bool stalled = false;
        while(!sub.outcome())
        {
            auto batch = sub.read(steady_clock::now() + 50ms);
            if(!batch)
                continue;
            bool stall = false;
            for(std::size_t f = 0; f < batch->frames(); ++f)
                if(auto id = check(*batch, f, "writer"))
                {
                    if(pulled_[*id]++)
                        alarm("image_id " + std::to_string(*id) + " pulled twice");
                    stall |= *id >= c_.stall_at;
                }
            written_[w] += batch->frames();
            if(w == 0 && c_.stall == "writer")
                maybe_stall(stall, stalled);
        }
        outcomes_[w] = sub.outcome();
    }

    void maybe_stall(bool due, bool &stalled)
    {
        if(!c_.stall_ms || !due || stalled)
            return;
        stalled = true;
        stall_began_ = steady_clock::now();
        std::this_thread::sleep_for(milliseconds(c_.stall_ms));
    }

    void check_every(Subscription &sub)
    {
        std::uint64_t next = 0;
        bool stalled = false;
        while(!sub.outcome())
            if(auto batch = sub.read(steady_clock::now() + 50ms))
            {
                for(std::size_t f = 0; f < batch->frames(); ++f)
                    if(auto id = check(*batch, f, "every"); id && *id != next++)
                        alarm("every: image_id " + std::to_string(*id) + " where " +
                              std::to_string(next - 1) + " was due");
                if(c_.stall == "every")
                    maybe_stall(next > c_.stall_at, stalled);
            }
        every_frames_ = next;
        every_outcome_ = sub.outcome();
    }

    void check_latest(Subscription &sub)
    {
        std::optional<std::uint64_t> last;
        while(!sub.outcome())
            if(auto batch = sub.read(steady_clock::now() + 50ms))
                for(std::size_t f = 0; f < batch->frames(); ++f)
                    if(auto id = check(*batch, f, "latest"))
                    {
                        if(last && *id <= *last)
                            alarm("latest: image_id " + std::to_string(*id) + " after " +
                                  std::to_string(*last));
                        last = id;
                        ++latest_frames_;
                    }
        latest_last_ = last;
        latest_outcome_ = sub.outcome();
        latest_health_ = sub.health();
    }

    static const char *name(std::optional<Outcome> o)
    {
        if(!o)
            return "none";
        return *o == Outcome::End ? "End" : *o == Outcome::Failed ? "Failed" : "Cancelled";
    }

    static void print_health(const char *name, const Health &h)
    {
        std::printf("  %s: frames %llu, skipped %llu, every %u, latest %u, failed_every %u, "
                    "pressure %d, slots_free %u, slots_held %u, started %d, transport %s%s%s\n",
                    name, (unsigned long long)h.frames, (unsigned long long)h.skipped, h.every,
                    h.latest, h.failed_every, int(h.pressure), h.slots_free, h.slots_held,
                    int(h.started), h.transport.c_str(), h.failure.empty() ? "" : ", failure ",
                    h.failure.c_str());
    }

    void report(const Health &h, steady_clock::time_point claimed_at)
    {
        auto claimed = next_;
        double wall = first_arrival_ ? duration<double>(claimed_at - *first_arrival_).count() : 0;
        std::printf("\nseries %llu: %llu images announced, %llu received, %llu claimed and "
                    "published%s\n",
                    (unsigned long long)series_.value_or(0),
                    (unsigned long long)images_.value_or(0), (unsigned long long)arrived_,
                    (unsigned long long)claimed, end_seen_ ? ", end received" : ", NO END");
        if(claimed && wall > 0)
            std::printf("  %.0f Hz, %.2f GB/s over %.2f s; sizes min %.3f / mean %.3f / max %.3f "
                        "MiB\n",
                        claimed / wall, bytes_ / wall / 1e9, wall, min_size_ / 1048576.0,
                        bytes_ / double(arrived_) / 1048576.0, max_size_ / 1048576.0);
        if(most_late_ms_ >= least_late_ms_)
            std::printf("  arrival behind the detector's start_time: %.0f ms at most, past the "
                        "least\n",
                        most_late_ms_ - least_late_ms_);
        if(claimed)
            std::printf("  per frame in a puller: %.3f ms busy, of which hash %.3f ms and copy "
                        "and publish %.3f ms; pullers busy %.0f%% of the series\n",
                        busy_ns_ / 1e6 / claimed, hash_ns_ / 1e6 / claimed,
                        copy_ns_ / 1e6 / claimed, busy_ns_ / 1e7 / wall / c_.pullers);
        std::printf("  verify=%s: the hash runs at %.1f GB/s on a hot buffer, %.1f GB/s in the "
                    "pullers; %llu frames hashed in full by subscribers\n",
                    c_.verify.c_str(), hash_gbps(),
                    c_.verify == "full" && hash_ns_ ? fully_hashed_bytes_ / double(hash_ns_) : 0.0,
                    (unsigned long long)checked_in_full_.load());
        if(series_wall_ > 0)
            std::printf("  tool cpu over the series: %.2f cores (%.1f s in %.2f s)\n",
                        series_cpu_ / series_wall_, series_cpu_, series_wall_);
        turn_waits_.print("waits for the turn");
        acquire_waits_.print("waits in acquire");
        std::uint64_t pulled = 0, twice = 0, missing = 0;
        for(std::uint64_t i = 0; i < claimed && i < c_.max_images; ++i)
        {
            auto n = pulled_[i].load();
            pulled += n;
            twice += n > 1;
            missing += n == 0;
        }
        std::printf("  writers:");
        for(std::uint64_t w = 0; w < c_.writers; ++w)
            std::printf(" %llu (%s)", (unsigned long long)written_[w].load(), name(outcomes_[w]));
        std::printf("; %llu distinct of %llu claimed, %llu not pulled, %llu twice\n",
                    (unsigned long long)(pulled - twice), (unsigned long long)claimed,
                    (unsigned long long)missing, (unsigned long long)twice);
        if(c_.stall_ms)
            std::printf("  %s stalled %llu ms from image_id %llu%s\n",
                        c_.stall == "every" ? "the every session" : "writer 0",
                        (unsigned long long)c_.stall_ms, (unsigned long long)c_.stall_at,
                        stall_began_ ? "" : " (NEVER REACHED)");
        std::printf("  every: %llu frames in order (%s)\n", (unsigned long long)every_frames_,
                    name(every_outcome_));
        std::printf(
            "  latest: %llu frames read, %llu not read, the last %lld (%s); its health: "
            "frames %llu, skipped %llu; the publisher sent it %llu\n",
            (unsigned long long)latest_frames_, (unsigned long long)(claimed - latest_frames_),
            latest_last_ ? (long long)*latest_last_ : -1LL, name(latest_outcome_),
            (unsigned long long)latest_health_.frames, (unsigned long long)latest_health_.skipped,
            (unsigned long long)(h.frames - h.skipped));
        print_health("health", h);
        if(missing && !failed_)
            alarms_.push_back(std::to_string(missing) + " claimed frames no writer pulled");
        if(every_frames_ != claimed && !failed_)
            alarms_.push_back("every received " + std::to_string(every_frames_) + " of " +
                              std::to_string(claimed));
        for(auto &a : alarms_)
            std::printf("ALARM: %s\n", a.c_str());
        std::printf("%s\n", alarms_.empty() ? "OK" : "FAILED");
    }

    Config c_;
    Publisher *publisher_ = nullptr;
    std::vector<std::atomic<std::uint64_t>> hash_, edges_;
    std::vector<std::atomic<std::uint64_t>> size_;
    std::vector<std::atomic<std::uint8_t>> pulled_;

    std::mutex lock_;
    std::condition_variable turn_;
    std::uint64_t next_ = 0, highest_seen_ = 0;
    bool claiming_ = false, failed_ = false;
    std::atomic<bool> stop_{false}, end_seen_{false};
    std::optional<std::uint64_t> series_, images_;
    steady_clock::time_point last_claim_;
    std::vector<std::string> alarms_;

    std::mutex stats_lock_;
    std::optional<steady_clock::time_point> first_arrival_;
    double least_late_ms_ = 1e300, most_late_ms_ = -1e300;
    std::uint64_t arrived_ = 0, bytes_ = 0, min_size_ = ~0ull, max_size_ = 0;
    Waits turn_waits_, acquire_waits_;
    std::atomic<std::int64_t> busy_ns_{0}, hash_ns_{0}, copy_ns_{0};
    std::atomic<std::uint64_t> fully_hashed_bytes_{0}, checked_in_full_{0};
    double cpu_at_first_ = 0, series_cpu_ = 0, series_wall_ = 0;

    std::atomic<std::uint64_t> written_[64]{};
    std::optional<Outcome> outcomes_[64];
    std::optional<steady_clock::time_point> stall_began_;
    std::uint64_t every_frames_ = 0, latest_frames_ = 0;
    std::optional<std::uint64_t> latest_last_;
    std::optional<Outcome> every_outcome_, latest_outcome_;
    Health latest_health_;
};
} // namespace

int main(int argc, char **argv)
{
    try
    {
        auto config = parse_args(argc, argv);
        if(config.writers > 64 || !config.writers || !config.pullers)
            throw std::invalid_argument("1 to 64 writers, and a puller at least");
        if(config.stall != "writer" && config.stall != "every")
            throw std::invalid_argument("stall is writer or every");
        if(config.verify != "full" && config.verify != "sample" && config.verify != "off")
            throw std::invalid_argument("verify is full, sample or off");
        return Ingest(config).run();
    }
    catch(const std::exception &e)
    {
        std::fprintf(stderr, "ingest_eiger: %s\n", e.what());
        return 2;
    }
}
