// SPDX-FileCopyrightText: 2026 Copyright contributors to the tango-ucx project
// SPDX-License-Identifier: LGPL-3.0-or-later
// Not a test: captures one Stream V2 series from a detector or the simulator, and sends series
// made from it to an ingest such as ingest_eiger. Run by hand:
//
//     eiger_sender capture dir=<path> [endpoint=tcp://127.0.0.1:31001] [timeout_s=30]
//     eiger_sender send dir=<path> [bind=tcp://127.0.0.1:31001] [frames=3000] [frame_time=0]
//         [series_id=1] [mode=block|drop] [send_timeout_ms=500] [sndhwm=4] [peers=3]
//         [max_drops_in_row=20] [io_threads=1]
//
// Each image sent cycles through the captured ones: a fresh header with its own series_id,
// series_unique_id, image_id and times, the captured image's other items, and its data item as
// captured. frame_time=0 sends as fast as the receivers take. mode=drop gives up on a message
// after send_timeout_ms and counts it, as the simulator does, and stops after max_drops_in_row in
// a row, when the receivers are gone; mode=block waits. Before the start,
// the sender waits for `peers` receivers to connect.
#include "fixtures/stream_v2.h"

#include <zmq.hpp>

#include <algorithm>
#include <chrono>
#include <cstdio>
#include <cstring>
#include <ctime>
#include <filesystem>
#include <fstream>
#include <map>
#include <random>
#include <string>
#include <thread>
#include <vector>

using namespace TangoUcx::test;
using namespace std::chrono;
namespace fs = std::filesystem;

namespace
{
struct Config
{
    std::string dir, endpoint = "tcp://127.0.0.1:31001", bind = "tcp://127.0.0.1:31001",
                     mode = "block";
    std::uint64_t timeout_s = 30, frames = 3000, series_id = 1, send_timeout_ms = 500, sndhwm = 4,
                  peers = 3, max_drops_in_row = 20, io_threads = 1;
    double frame_time = 0;
};

Config parse_args(int argc, char **argv)
{
    Config c;
    std::map<std::string, std::string *> texts{
        {"dir", &c.dir}, {"endpoint", &c.endpoint}, {"bind", &c.bind}, {"mode", &c.mode}};
    std::map<std::string, std::uint64_t *> numbers{{"timeout_s", &c.timeout_s},
                                                   {"frames", &c.frames},
                                                   {"series_id", &c.series_id},
                                                   {"send_timeout_ms", &c.send_timeout_ms},
                                                   {"sndhwm", &c.sndhwm},
                                                   {"peers", &c.peers},
                                                   {"max_drops_in_row", &c.max_drops_in_row},
                                                   {"io_threads", &c.io_threads}};
    for(int i = 2; i < argc; ++i)
    {
        std::string arg = argv[i];
        auto eq = arg.find('=');
        if(eq == std::string::npos)
            throw std::invalid_argument("expected key=value, got " + arg);
        auto key = arg.substr(0, eq), value = arg.substr(eq + 1);
        if(auto t = texts.find(key); t != texts.end())
            *t->second = value;
        else if(auto n = numbers.find(key); n != numbers.end())
            *n->second = std::stoull(value);
        else if(key == "frame_time")
            c.frame_time = std::stod(value);
        else
            throw std::invalid_argument("unknown key " + key);
    }
    if(c.dir.empty())
        throw std::invalid_argument("dir= is needed");
    if(c.mode != "block" && c.mode != "drop")
        throw std::invalid_argument("mode is block or drop");
    return c;
}

std::span<const std::byte> bytes_of(const zmq::message_t &m)
{
    return {static_cast<const std::byte *>(m.data()), m.size()};
}
void write_file(const fs::path &path, std::span<const std::byte> bytes)
{
    std::ofstream out(path, std::ios::binary);
    out.write(reinterpret_cast<const char *>(bytes.data()), std::streamsize(bytes.size()));
    if(!out)
        throw std::runtime_error("cannot write " + path.string());
}
std::vector<std::byte> read_file(const fs::path &path)
{
    std::ifstream in(path, std::ios::binary);
    std::vector<std::byte> bytes(fs::file_size(path));
    in.read(reinterpret_cast<char *>(bytes.data()), std::streamsize(bytes.size()));
    if(!in)
        throw std::runtime_error("cannot read " + path.string());
    return bytes;
}
double cpu_seconds()
{
    timespec t{};
    clock_gettime(CLOCK_PROCESS_CPUTIME_ID, &t);
    return double(t.tv_sec) + t.tv_nsec / 1e9;
}

int capture(const Config &c)
{
    fs::create_directories(c.dir);
    zmq::context_t context;
    zmq::socket_t socket(context, zmq::socket_type::pull);
    socket.set(zmq::sockopt::rcvtimeo, int(c.timeout_s * 1000));
    socket.connect(c.endpoint);
    std::printf("capturing from %s into %s; arm and trigger the detector\n", c.endpoint.c_str(),
                c.dir.c_str());
    std::fflush(stdout);
    std::optional<std::uint64_t> series;
    std::uint64_t images = 0, bytes = 0;
    for(bool started = false;;)
    {
        zmq::message_t m;
        if(!socket.recv(m))
            throw std::runtime_error("no message within timeout_s");
        auto h = stream_v2::Reader(bytes_of(m)).header();
        if(!h.series_id || (series && *series != *h.series_id))
            throw std::runtime_error("a message of another series, or of none");
        series = h.series_id;
        if(h.type == "start")
        {
            write_file(fs::path(c.dir) / "start.cbor", bytes_of(m));
            started = true;
        }
        else if(h.type == "image" && h.image_id && started)
        {
            char name[32];
            std::snprintf(name, sizeof name, "image_%06llu.cbor", (unsigned long long)*h.image_id);
            write_file(fs::path(c.dir) / name, bytes_of(m));
            ++images;
            bytes += m.size();
        }
        else if(h.type == "end" && started)
        {
            write_file(fs::path(c.dir) / "end.cbor", bytes_of(m));
            break;
        }
        else
            throw std::runtime_error("a '" + h.type + "' message before the start, or unknown");
    }
    std::printf("captured series %llu: start, %llu images of %.3f MiB on average, end\n",
                (unsigned long long)*series, (unsigned long long)images,
                images ? bytes / double(images) / 1048576 : 0.0);
    return 0;
}

// A message to send: pieces of a small buffer of fresh items and spans of captured ones.
class Message
{
  public:
    stream_v2::Writer small()
    {
        return stream_v2::Writer(fresh_);
    }
    void mark()
    {
        if(fresh_.size() > marked_)
            pieces_.push_back({true, marked_, fresh_.size() - marked_, {}});
        marked_ = fresh_.size();
    }
    void captured(std::span<const std::byte> bytes)
    {
        mark();
        pieces_.push_back({false, 0, bytes.size(), bytes});
    }
    zmq::message_t build()
    {
        mark();
        std::size_t total = 0;
        for(auto &p : pieces_)
            total += p.bytes;
        zmq::message_t m(total);
        auto *out = static_cast<std::byte *>(m.data());
        for(auto &p : pieces_)
        {
            std::memcpy(out, p.fresh ? fresh_.data() + p.from : p.span.data(), p.bytes);
            out += p.bytes;
        }
        return m;
    }

  private:
    struct Piece
    {
        bool fresh;
        std::size_t from, bytes;
        std::span<const std::byte> span;
    };
    std::vector<std::byte> fresh_;
    std::vector<Piece> pieces_;
    std::size_t marked_ = 0;
};

std::uint64_t nanoseconds(std::pair<std::uint64_t, std::uint64_t> rational)
{
    if(!rational.second)
        throw std::runtime_error("a time with a zero denominator");
    return std::uint64_t(double(rational.first) * 1e9 / double(rational.second));
}

struct Times
{
    std::uint64_t start_ns, stop_ns;
};

// The captured message with its series fields replaced, and the image's if `times` is given.
zmq::message_t rebuild(const std::vector<stream_v2::Entry> &entries, std::uint64_t series,
                       const std::string &unique, std::uint64_t count, std::uint64_t image_id,
                       std::optional<Times> times)
{
    Message m;
    auto w = m.small();
    w.head(6, stream_v2::k_self_described);
    w.head(5, entries.size());
    for(auto &e : entries)
    {
        w.text(e.key);
        if(e.key == "series_id")
            w.unsigned_int(series);
        else if(e.key == "series_unique_id")
            w.text(unique);
        else if(e.key == "number_of_images")
            w.unsigned_int(count);
        else if(e.key == "image_id" && times)
            w.unsigned_int(image_id);
        else if(e.key == "start_time" && times)
            w.rational(times->start_ns, 1'000'000'000);
        else if(e.key == "stop_time" && times)
            w.rational(times->stop_ns, 1'000'000'000);
        else if(e.key == "real_time" && times)
            w.rational(times->stop_ns - times->start_ns, 1'000'000'000);
        else
            m.captured(e.value);
    }
    return m.build();
}

std::optional<std::uint64_t> time_of(const std::vector<stream_v2::Entry> &entries,
                                     std::string_view key)
{
    for(auto &e : entries)
        if(e.key == key)
            return nanoseconds(stream_v2::Reader(e.value).rational());
    return {};
}

// Waits for `peers` connections to the bound socket; false at the deadline.
bool wait_for_peers(zmq::context_t &context, zmq::socket_t &socket, const Config &c)
{
    zmq::socket_t monitor(context, zmq::socket_type::pair);
    monitor.set(zmq::sockopt::rcvtimeo, 200);
    monitor.connect("inproc://eiger-sender-monitor");
    socket.bind(c.bind);
    std::uint64_t accepted = 0;
    for(auto until = steady_clock::now() + seconds(c.timeout_s);
        accepted < c.peers && steady_clock::now() < until;)
    {
        zmq::message_t event, address;
        if(!monitor.recv(event))
            continue;
        (void)monitor.recv(address);
        std::uint16_t id;
        std::memcpy(&id, event.data(), sizeof id);
        accepted += id == ZMQ_EVENT_ACCEPTED;
    }
    return accepted >= c.peers;
}

struct Held
{
    std::vector<double> ms;
    void print() const
    {
        auto sorted = ms;
        std::sort(sorted.begin(), sorted.end());
        double total = 0;
        std::size_t over = 0;
        for(auto v : sorted)
        {
            total += v;
            over += v > 1.0;
        }
        auto at = [&](double q)
        { return sorted.empty() ? 0.0 : sorted[std::size_t(q * (sorted.size() - 1))]; };
        std::printf("  held in send: median %.3f ms, p99 %.3f ms, max %.1f ms, total %.0f ms, "
                    "%zu over 1 ms\n",
                    at(0.5), at(0.99), at(1.0), total, over);
    }
};

int send(const Config &c)
{
    std::vector<fs::path> paths;
    for(auto &entry : fs::directory_iterator(c.dir))
        if(entry.path().filename().string().starts_with("image_"))
            paths.push_back(entry.path());
    std::sort(paths.begin(), paths.end());
    if(paths.empty())
        throw std::runtime_error("no captured images in " + c.dir);
    auto start = read_file(fs::path(c.dir) / "start.cbor");
    auto end = read_file(fs::path(c.dir) / "end.cbor");
    std::vector<std::vector<std::byte>> images;
    std::vector<std::vector<stream_v2::Entry>> entries;
    for(auto &p : paths)
        images.push_back(read_file(p));
    for(auto &image : images)
        entries.push_back(stream_v2::Reader(image).entries());

    auto real = time_of(entries[0], "real_time").value_or(0);
    auto period = c.frame_time > 0 ? std::uint64_t(c.frame_time * 1e9) : 0;
    if(!period && entries.size() > 1)
    {
        auto t0 = time_of(entries[0], "start_time"), t1 = time_of(entries[1], "start_time");
        period = t0 && t1 && *t1 > *t0 ? *t1 - *t0 : real;
    }
    std::mt19937_64 random(std::random_device{}());
    char unique[64];
    std::snprintf(unique, sizeof unique, "eiger-sender-%llu-%016llx",
                  (unsigned long long)c.series_id, (unsigned long long)random());

    zmq::context_t context(int(c.io_threads));
    zmq::socket_t socket(context, zmq::socket_type::push);
    socket.set(zmq::sockopt::sndhwm, int(c.sndhwm));
    socket.set(zmq::sockopt::sndtimeo, c.mode == "drop" ? int(c.send_timeout_ms) : -1);
    socket.set(zmq::sockopt::linger, 10'000);
    if(zmq_socket_monitor(socket.handle(), "inproc://eiger-sender-monitor", ZMQ_EVENT_ACCEPTED))
        throw zmq::error_t();
    std::printf("%zu captured images; waiting on %s for %llu receivers\n", images.size(),
                c.bind.c_str(), (unsigned long long)c.peers);
    std::fflush(stdout);
    if(!wait_for_peers(context, socket, c))
        throw std::runtime_error("the receivers did not connect within timeout_s");

    std::uint64_t sent = 0, dropped = 0, in_row = 0, bytes = 0, min_size = ~0ull, max_size = 0;
    std::optional<std::uint64_t> first_dropped;
    Held held;
    auto post = [&](zmq::message_t m, std::optional<std::uint64_t> image_id)
    {
        auto n = m.size();
        auto asked = steady_clock::now();
        bool ok = socket.send(m, zmq::send_flags::none).has_value();
        held.ms.push_back(duration<double, std::milli>(steady_clock::now() - asked).count());
        in_row = ok ? 0 : in_row + 1;
        if(!ok)
        {
            ++dropped;
            if(!first_dropped && image_id)
                first_dropped = image_id;
            return;
        }
        if(image_id)
        {
            ++sent;
            bytes += n;
            min_size = std::min<std::uint64_t>(min_size, n);
            max_size = std::max<std::uint64_t>(max_size, n);
        }
    };
    auto start_entries = stream_v2::Reader(start).entries();
    post(rebuild(start_entries, c.series_id, unique, c.frames, 0, {}), {});
    auto t0 = steady_clock::now();
    auto cpu0 = cpu_seconds();
    std::uint64_t i = 0;
    for(; i < c.frames && in_row < c.max_drops_in_row; ++i)
    {
        if(c.frame_time > 0)
            std::this_thread::sleep_until(t0 + duration<double>(i * c.frame_time));
        Times times{i * period, i * period + real};
        post(rebuild(entries[i % entries.size()], c.series_id, unique, c.frames, i, times), i);
    }
    auto wall = duration<double>(steady_clock::now() - t0).count();
    auto cpu = cpu_seconds() - cpu0;
    auto end_entries = stream_v2::Reader(end).entries();
    post(rebuild(end_entries, c.series_id, unique, c.frames, 0, {}), {});

    std::printf("series %llu (%s): %llu images sent, %llu messages dropped",
                (unsigned long long)c.series_id, c.mode.c_str(), (unsigned long long)sent,
                (unsigned long long)dropped);
    if(first_dropped)
        std::printf(", the first image_id %llu", (unsigned long long)*first_dropped);
    if(i < c.frames)
        std::printf("; STOPPED at image_id %llu after %llu drops in a row", (unsigned long long)i,
                    (unsigned long long)in_row);
    std::printf("\n  %.0f Hz, %.2f GB/s over %.2f s; sizes min %.3f / mean %.3f / max %.3f MiB; "
                "sender cpu %.2f cores\n",
                sent / wall, bytes / wall / 1e9, wall, (sent ? min_size : 0) / 1048576.0,
                sent ? bytes / double(sent) / 1048576 : 0.0, max_size / 1048576.0, cpu / wall);
    held.print();
    return dropped ? 1 : 0;
}
} // namespace

int main(int argc, char **argv)
{
    try
    {
        if(argc < 2)
            throw std::invalid_argument("capture or send, then key=value");
        auto config = parse_args(argc, argv);
        std::string what = argv[1];
        if(what == "capture")
            return capture(config);
        if(what == "send")
            return send(config);
        throw std::invalid_argument("capture or send, not " + what);
    }
    catch(const std::exception &e)
    {
        std::fprintf(stderr, "eiger_sender: %s\n", e.what());
        return 2;
    }
}
