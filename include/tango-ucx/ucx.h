// SPDX-FileCopyrightText: 2026 Copyright contributors to the tango-ucx project
// SPDX-License-Identifier: LGPL-3.0-or-later
#pragma once

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

namespace TangoUcx
{

using Deadline = std::chrono::steady_clock::time_point;
enum class Element : std::uint8_t
{
    U8,
    U16,
    U32,
    U64,
    I8,
    I16,
    I32,
    I64,
    F32,
    F64,
    Bytes
};
enum class Outcome : std::uint8_t
{
    End = 1,
    Failed,
    Cancelled
};

// A retained part: state beside the frames, such as a flat field, a mask or a run's results,
// that the device writes at any time and every session receives before the first frame that
// names it. An array of an element and a shape, or, with max_bytes and no shape, bytes up to
// that many. Each part counts twice against the publisher's budget and the subscriber's.
struct PartDescription
{
    std::string name; // 1 to 64 letters, digits, '_', '-', '.' or '/'; one per description
    Element element = Element::U8;
    std::vector<std::uint64_t> shape;
    std::uint64_t max_bytes = 0; // nonzero, with an empty shape: bytes up to this many
};
struct Description
{
    Element element = Element::U8;
    std::vector<std::uint64_t> shape;
    std::uint32_t field_bytes = 0;
    std::string field_dtype;
    std::uint64_t max_payload_bytes = 0; // nonzero, with an empty shape: an opaque stream
    std::string application_text;       // the device's own, in UTF-8. Subscribers get it unchanged.
    std::vector<PartDescription> parts; // at most 16
};
struct PublisherLimits
{
    std::uint64_t budget = 1ull << 30;
    std::uint32_t max_sessions = 8;
    bool allow_every = false;
    std::chrono::milliseconds pressure_timeout{0};
    int gpu = -1;          // source payloads on this GPU; records remain in host memory
    int progress_cpu = -1; // -1 inherits affinity; otherwise reserve this physical core in-process
    std::string net_devices; // UCX NET_DEVICES selector; empty inherits environment/defaults
    // A lent ring: the device keeps the source ring as its own buffers, such as a camera's grab
    // buffers, and publishes each slot from one of them with Slot::publish_from. Host only.
    bool lend_source = false;
};
// How a subscription takes frames. Every takes each frame, and Pull takes the ranges the device's
// set of pullers hands it: both hold the device, which waits for them, and both join before the
// device starts. Latest takes the newest frame when it has room, and never holds the device.
enum class Delivery : std::uint8_t
{
    Every,
    Latest,
    Pull
};
struct SubscriptionOptions
{
    Delivery delivery = Delivery::Every;
    // A puller's frames at each of its turns: at least 1 for Pull, and 0 for the others. A range
    // is whole batches, no more than the receive ring holds, and the same for every puller of
    // the set.
    std::uint32_t range = 0;
    // Go on from series to series of the device: Subscription::next moves to the next.
    bool follow = false;
    std::uint64_t budget = 256ull << 20;
    std::uint32_t batch = 1;
    std::chrono::microseconds max_wait{10'000};
    double max_rate = 0; // frames a second at most: Latest only, 0 for no limit
    int gpu = -1;
    bool allow_gpu_over_tcp = false;
    std::string label;
    int pinned = -1;       // pinned host receive for uploads on this GPU; exclusive with gpu
    int progress_cpu = -1; // -1 inherits affinity; otherwise reserve this physical core in-process
    std::string net_devices; // UCX NET_DEVICES selector; empty inherits environment/defaults
};
struct NetworkDevice
{
    std::string name;
    int numa_node = -1; // unknown when sysfs does not provide locality
};
struct Topology
{
    int cpu = -1, numa_node = -1;
    int ring_numa_node = -1;                // sampled host pages: -1 unknown (also CUDA), -2 mixed
    std::string allowed_cpus, sibling_cpus; // Linux CPU lists; siblings include cpu itself
    std::vector<NetworkDevice> network_devices; // selected endpoint devices, deduplicated
};
struct Health
{
    std::uint64_t frames = 0, skipped = 0;
    std::uint32_t every = 0, latest = 0, failed_every = 0; // every: with the pullers
    bool pressure = false;
    std::uint32_t pressure_from = 0, slots_free = 0, slots_held = 0;
    std::uint64_t last_index = 0, transfer_max_ns = 0, transfer_mean_ns = 0;
    std::uint64_t quarantined_bytes = 0;
    bool memory_hooks = true;
    bool started = false; // a publisher's: ucx_start started it, before any finish()
    std::string transport, failure;
    Topology topology; // sampled on the progress thread at setup and as endpoints come and go
};
class Publisher;
class Subscription;
class Batch;
class GpuView;
struct GpuStream;
namespace transport
{
struct Engine;
struct Pub;
struct Rings;
struct PartsView;
struct Sub;
struct Follow;
struct Reopen;
class PendingSubscription;
std::string handle(Publisher &, std::string_view);
std::string ucx_stream(const Publisher &);
std::string ucx_sessions(const Publisher &);
Subscription follow(Subscription, Reopen);
// A GPU batch's one hold: when its last copy ends, the batch's event is recorded on the stream.
std::shared_ptr<void> begin_gpu_view(const Batch &, GpuStream);
const void *gpu_payload(const Batch &, std::size_t);
} // namespace transport

class Slot
{
  public:
    Slot() = default;
    Slot(Slot &&) noexcept;
    Slot &operator=(Slot &&) noexcept;
    Slot(const Slot &) = delete;
    Slot &operator=(const Slot &) = delete;
    ~Slot();
    std::span<std::byte> payload();
    std::span<std::byte> fields();
    // Queue all writes on this stream before publishing or cancelling the slot.
    void *gpu_payload(GpuStream);
    std::size_t payload_bytes() const; // capacity of the source slot
    void publish(std::optional<std::uint64_t> timestamp_ns = {}) &&;
    // An opaque frame of 1 to payload_bytes() bytes; a refused length leaves the slot held.
    void publish_bytes(std::size_t bytes, std::optional<std::uint64_t> timestamp_ns = {}) &&;
    // A lent ring's slot has no memory of its own: it is published from the device's buffer
    // `buffer` of Publisher::lent_ring, of `bytes` for an opaque stream. `done` runs on the
    // publisher's thread once no session reads that buffer for this frame; it must be short and
    // must not call the publisher. Several slots may be published from one buffer. When this
    // throws, the buffer stays the device's and `done` never runs.
    void publish_from(std::uint32_t buffer, std::function<void()> done,
                      std::optional<std::size_t> bytes = {},
                      std::optional<std::uint64_t> timestamp_ns = {}) &&;

  private:
    friend class Publisher;
    Slot(std::shared_ptr<transport::Pub>, std::uint32_t);
    std::shared_ptr<transport::Pub> state_;
    std::uint32_t index_ = 0;
    bool active_ = false;
};

// Lives as long as the device: its UCX context, worker, progress thread and arena are kept
// across publisher instances. Each instance has one description, its own instance ID and
// sessions, and frame indices from 0. ucx_start, acquire, finish, health and description act
// on the active instance.
class Publisher
{
  public:
    explicit Publisher(PublisherLimits); // no instance until begin
    // Publisher(limits), then begin(description).
    explicit Publisher(Description, PublisherLimits = {});
    Publisher(Publisher &&) noexcept;
    Publisher &operator=(Publisher &&) noexcept;
    Publisher(const Publisher &) = delete;
    Publisher &operator=(const Publisher &) = delete;
    ~Publisher();
    // Finishes the active instance, waits until nothing of it is still being sent, and makes a
    // new one. An every session or a puller still owed frames holds it, as it holds acquire, and
    // pressure_timeout evicts it; at the deadline the sessions still owed are evicted and begin
    // goes on. A latest session never holds it. The earlier instance closes its sessions
    // meanwhile, after their End. A refused description throws and leaves the active instance
    // as it was.
    void begin(Description, Deadline);
    void ucx_start(); // slots are granted from here on; every and pull join before it
    // The start fence: waits until at least `every` every sessions and pullers are ready, then
    // starts. False at the deadline, or when the instance finishes first, without starting.
    // True when the instance is started, also by an earlier call.
    bool ucx_start(std::uint32_t every, Deadline);
    // An array stream's slot. An opaque stream refuses it.
    std::optional<Slot> acquire(Deadline);
    // An opaque stream's slot of `bytes`, 1 to max_payload_bytes. In a host source log it takes
    // only those bytes. An array stream refuses it.
    std::optional<Slot> acquire(Deadline, std::size_t bytes);
    // Ends the active instance with the outcome the device states: End after its last frame, or
    // Cancelled when it stopped early. The first finish wins. A begin that finds the instance
    // unfinished cancels it, and a failed GPU source or a frame no puller received fails it,
    // whatever the device stated. Each session's End carries the outcome, and a session that
    // received all that was published ends with it.
    void finish(Outcome = Outcome::End);
    Health health() const;
    Description description() const; // the active instance's; throws when there is none
    // The active instance's lent ring: its buffers, each as large as a source slot, back to back,
    // registered with UCX. Empty without lend_source or an instance, and once the instance
    // finishes. Valid until the next begin.
    std::span<std::byte> lent_ring() const;
    // Writes a retained part the active description declares: a new revision, which every frame
    // published from here on names. Revisions count from 1 for the life of the Publisher, across
    // all its parts. A part outlives a series while the next description declares it the same
    // way, so a device writes one only when it changed. An array part takes all its bytes, a
    // part of bytes 0 to max_bytes. ucx_start refuses while a declared part was never written.
    void write_part(std::string_view name, std::span<const std::byte> bytes);

  private:
    friend class Slot;
    friend struct transport::Sub;
    friend std::string transport::handle(Publisher &, std::string_view);
    friend std::string transport::ucx_stream(const Publisher &);
    friend std::string transport::ucx_sessions(const Publisher &);
    std::shared_ptr<transport::Engine> p_;
};

// The application's CUDA stream; null is the default stream.
struct GpuStream
{
    void *handle = nullptr;
};

class Batch
{
  public:
    Batch() = default;
    Batch(Batch &&) noexcept;
    Batch &operator=(Batch &&) noexcept;
    Batch(const Batch &) = delete;
    Batch &operator=(const Batch &) = delete;
    ~Batch();
    std::size_t frames() const;
    std::uint64_t index(std::size_t frame) const;
    std::span<const std::byte> payload(std::size_t frame) const; // one frame's, in host memory
    std::size_t payload_bytes(std::size_t frame) const;
    const void *payload() const; // the packed array; an opaque batch has none
    const void *records() const;
    // A retained part as a frame names it: of the part, the newest revision written before the
    // frame was published, in host memory. Valid while the batch, or a copy of it, is held.
    // Throws for a name the description does not declare.
    std::span<const std::byte> part(std::string_view name, std::size_t frame) const;
    std::uint64_t part_revision(std::string_view name, std::size_t frame) const;
    bool gpu() const;
    Batch copy() const;
    GpuView gpu_view(GpuStream) &&; // one per batch; the view takes the batch
    void release_after(GpuStream);  // pinned host: call after queueing the last upload read

  private:
    friend class Subscription;
    friend std::shared_ptr<void> transport::begin_gpu_view(const Batch &, GpuStream);
    friend const void *transport::gpu_payload(const Batch &, std::size_t);
    Batch(std::shared_ptr<transport::Rings>, std::uint32_t);
    struct Copy;
    std::shared_ptr<transport::Rings> rings_;
    std::shared_ptr<Copy> copy_;
    std::uint32_t first_ = ~std::uint32_t{0};
    std::size_t frames_ = 0, frame_bytes_ = 0, record_stride_ = 0;
    const std::byte *payload_ = nullptr;
    const std::byte *records_ = nullptr;
    const std::uint64_t *placements_ = nullptr; // an opaque batch: each frame's position, length
    std::shared_ptr<const transport::PartsView> parts_;
    const std::uint64_t *revisions_ = nullptr; // each frame's, with parts declared
};
// Destroy it after the last kernel that reads the batch is queued on its stream.
class GpuView
{
  public:
    GpuView() = default;
    GpuView(GpuView &&) noexcept = default;
    GpuView &operator=(GpuView &&) noexcept;
    GpuView(const GpuView &) = delete;
    GpuView &operator=(const GpuView &) = delete;
    const void *payload() const;
    const void *payload(std::size_t frame) const;
    std::size_t payload_bytes(std::size_t frame) const;
    const void *records() const;
    std::size_t frames() const;

  private:
    friend class Batch;
    Batch batch_;
    std::shared_ptr<void> hold_; // ends before batch_, and records the batch's event
};

// A sequence of series of one device: one series, or with `follow` each series in turn. Read,
// outcome, description, the instance and health are the current series'.
class Subscription
{
  public:
    Subscription(); // out of line: the transport's Sub is incomplete here
    Subscription(Subscription &&) noexcept;
    Subscription &operator=(Subscription &&) noexcept;
    Subscription(const Subscription &) = delete;
    Subscription &operator=(const Subscription &) = delete;
    ~Subscription();
    // The current series' next batch. It never crosses into the next series.
    std::optional<Batch> read(Deadline);
    // Once the last batch has been read: End when this session received all it should and the
    // device finished the instance after its last frame; Cancelled when it received all that was
    // published but the device stopped early, or when it was closed or left first; Failed
    // otherwise.
    std::optional<Outcome> outcome() const;
    // A retained part's newest revision, once the series has ended with End, or Cancelled after
    // the publisher's End: results the device wrote after the last frame. Valid until next, or
    // until the subscription is destroyed. Throws before the outcome, when the series did not end
    // after End (it failed, or was closed first), and for a name the description does not declare.
    std::span<const std::byte> part(std::string_view name) const;
    std::uint64_t part_revision(std::string_view name) const;
    // Readable while a batch waits, once the series has ended, and, following, while the next
    // series waits for next. The same fd across series.
    int fd() const;
    const Description &description() const;
    std::uint64_t instance_id() const;     // the publisher instance of the current series
    std::uint64_t instance_number() const; // counts the device's series; 0 when it did not say
    // Following: moves to the next series, closing this one; batches of this one stay valid.
    // An every subscription joined it ahead, as this one ended; pull and latest join it here.
    // A series not joined shows as instance_number jumping by more than one. False at the
    // deadline, and always without follow.
    bool next(Deadline);
    // A puller leaves the set: it takes no new range, still receives the rest of the range it is
    // in, and then ends Cancelled; a range it took but had not begun goes whole to the others. It
    // stops following. For every and latest it is close.
    // Throws when the publisher cannot be told, and the subscription is then as it was.
    void leave(Deadline);
    void close(Deadline);
    Health health() const;

  private:
    friend class transport::PendingSubscription;
    friend Subscription transport::follow(Subscription, transport::Reopen);
    friend struct transport::Follow;
    explicit Subscription(std::unique_ptr<transport::Sub>);
    std::unique_ptr<transport::Sub> s_;
    std::shared_ptr<transport::Follow> f_;
};

} // namespace TangoUcx
