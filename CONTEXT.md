# tango-ucx

A bulk data plane for Tango devices. Tango carries discovery and control. UCX carries
frames and reports a peer that dies, so the publisher can reclaim everything a dead
subscriber held.

This file is the glossary. Each term has one meaning, and the code and documents use it in that
meaning only. For how the parts work together, read [How tango-ucx works](docs/guide.md).

## Language

### The stream and its frames

**Device**:
A Tango device. Never a GPU.
_Avoid_: device (for a GPU), device memory, device server (for the device itself)

**UCX stream**:
The high-rate data a device publishes alongside its attributes, one per device.
_Avoid_: bulk stream, stream (alone), channel, feed, topic

**Frame**:
One published payload together with its record. Interpreting a frame never needs a Tango
round trip.
_Avoid_: image, sample

**Opaque stream**:
A UCX stream whose payloads are bytes the library carries unchanged and does not interpret,
such as a detector's compressed frames. Each frame has its own length, up to a maximum.
Every other UCX stream is an array stream. All its frames have the one size its shape gives.
_Avoid_: raw stream, compressed stream, variable stream, blob stream

**Record**:
The fixed-size data published with one frame. It holds the frame index, the acquisition
timestamp and the application fields.
_Avoid_: metadata, stamp, frame metadata

**Application fields**:
The part of a record the device defines. It is a fixed number of bytes, described by a NumPy
dtype string that the library carries without interpreting.
_Avoid_: extension, user data, custom metadata

**Application text**:
A text the device defines for one publisher instance, such as where a writer puts its
files. It is part of the description, and the library carries it to every subscriber
without interpreting it.
_Avoid_: appendix, annotation, stream info

**Frame index**:
A frame's position in its publisher instance's publication order, starting at 0.
Every subscription sees the same index for the same frame.
_Avoid_: frame number, frame id, event counter

**Description**:
What every frame of a publisher instance is. It gives the element type, the shape, and the
size and dtype of the application fields. An opaque stream's description has no shape. It
gives the most bytes a frame may have instead. The description also holds the application
text.
_Avoid_: geometry, layout, schema, array terms

**Instance ID**:
The `instance_id` field identifies one publisher instance, from `begin` to finish, with one
description.
Each new publisher instance gets a new instance ID and restarts the frame index.
_Avoid_: epoch, generation, acquisition

**Batch**:
One or more frames of one subscription, delivered together. Their payloads form one packed
array and their records form another. An opaque batch's payloads are one run of bytes, each
frame directly after the one before it, and it has no array.
_Avoid_: chunk, frame list

**Batch size**:
The most frames a subscription puts in one batch. A batch may be shorter.
_Avoid_: chunk size

### Publishing

**Publisher**:
The part of a device that owns the UCX stream's source memory, grants sessions and
publishes frames. It lives as long as the device and keeps its UCX resources and its arena
across publisher instances.
_Avoid_: producer, server, engine

**Publisher instance**:
One run of a publisher with one description, started by `begin`. It has its own instance ID,
frame index from 0, sessions, slots and End. A publisher has at most one active instance.
Earlier ones may still be draining, closing their sessions once nothing of theirs is sent.
_Avoid_: incarnation, acquisition, epoch

**Series**:
A publisher instance as a subscriber sees it: the frames from one `begin` to its End. A
device's series are counted from 1 by the instance number.
_Avoid_: run, scan, acquisition

**Arena**:
The publisher's registered source memory, faulted in when it is made and kept across
instances. Each instance's source ring is a region of it. It is replaced only when a ring
needs more, or when an instance is quarantined.
_Avoid_: pool, cache, registration cache

**Start**:
The point at which a publisher begins to grant slots, set by the device with `ucx_start`.
No frame is published before it. An every subscription and a puller join before it and are
refused after it. A latest subscription joins at any time. A device may fence the start.
`ucx_start(every, deadline)` waits until that many every sessions and pullers are ready, and
starts only then.
_Avoid_: arm, go

**Slot**:
One frame-sized division of a ring. The device holds a source slot exclusively from
acquiring it until it publishes it as a frame or cancels it. An opaque stream's source slot
has the size the device acquired it with, or else the largest frame's, and the device says each
frame's length when it publishes.
_Avoid_: slot handle, publication, cell

**Lent ring**:
A source ring whose memory the device keeps as its own buffers, such as a camera's grab
buffers, set by `lend_source`. Its slots carry no memory. The device publishes each slot from
one of its buffers, and the publisher hands that buffer back once the frame's last send has
completed. The device's own copy into a slot goes away.
_Avoid_: zero copy, borrowed buffer, external memory

**Source log**:
An opaque stream's host source ring, unless it is lent. The device claims each frame's bytes
when it acquires the slot, so frames lie end to end in claim order, which is the order they are
routed in. Their bytes are released oldest first, once each frame's sends to every sessions and
pullers have completed. Latest sessions are sent a copy, so they hold none of the log.
_Avoid_: packed source ring, log buffer, term

**Pressure**:
The condition in which an every subscription has no room for another frame, or no puller of
a set has room for a range, so the publisher refuses new slots and the device must wait,
buffer or stop. In an opaque stream the room is checked as each frame is routed. The frame waits
for room in its sessions, the frames after it wait in the source, and the device waits once the
source is full. A puller that is passed over applies none.
_Avoid_: backpressure, stall, throttle

**Skip**:
A frame that a latest subscription does not receive because it had no room, or because its
publisher had no free copy for it. Skipped frames are counted and are never an error.
_Avoid_: drop, loss, discard

### Subscribing

**Subscriber**:
A process that receives a UCX stream.
_Avoid_: client, consumer, sink

**Subscription**:
What a subscriber holds to receive one UCX stream. That is one session at a time, its receive
ring, and the batches delivered from it. It ends when its session ends, unless it follows.
_Avoid_: stream (alone), reader, attachment, connection

**Delivery**:
Which frames a subscription receives. It is every, latest or pull. It is chosen when subscribing
and fixed for the subscription.
_Avoid_: flow policy, flow, ordered, lossless, lossy

**Every**:
Delivery of every frame of the publisher instance, in order, from frame index 0.
The subscription joins before the start, and applies pressure when it has no room.
_Avoid_: ordered, lossless, reliable

**Latest**:
Delivery of the newest frames the subscription has room for, skipping the rest. An
undelivered frame may be replaced by a newer one. A delivered frame never is.
_Avoid_: lossy, preview, freshest, conflate

**Pull**:
Delivery shared by a set of pullers. Each frame goes to exactly one puller, a range at a
time, and together they receive every frame. The pullers take their ranges in a fixed order,
and one that has no room for a range when its turn comes is passed over. A puller joins
before the start, or later a set that was there at the start. After a pass no rule says which puller has a frame. The records say it. Named
after ZeroMQ's PUSH/PULL.
_Avoid_: group, round-robin fan-out, load balancing

**Range**:
The consecutive frames one puller receives before the next puller's turn. It is a whole
number of batches, no more than the puller's ring depth, and the same for every puller of a
set. A batch never spans two ranges. A range whose puller has gone moves whole to the next
puller with room for the rest of it, and its frames wait until one has.
_Avoid_: block, stripe, shard

**Leave**:
A puller going out of its set without a gap. It takes no new range, receives the rest of the
range it is in, and then ends cancelled. A range it took but had not begun moves whole.
_Avoid_: unsubscribe, quit

**Follow**:
A subscription going on from one series of a device to the next, through `next`. An every
subscription joins the next series as the last ends; pull and latest join it in `next`. A
series that began and ended meanwhile is not joined, and the instance number jumps.
_Avoid_: watch, reconnect, auto-resubscribe

**Missing**:
A frame that no puller of a set received and released. Either it was in the ring of a puller that
ended before End without leaving, or it came while no puller was in the set. Missing frames are
counted, never sent again, and every puller that reaches End is told the count and ends
failed.
_Avoid_: lost frame, dropped frame

**Fan-out**:
Every subscription receiving its own copy of the frames its delivery entitles it to. This
is the relationship between subscriptions unless they pull.
_Avoid_: broadcast, multicast

### Sessions and memory

**Session**:
The publisher's grant to one subscription, with an identity. It lasts until the subscriber
closes it, either side dies, or the publisher evicts it. There is exactly one session per
subscription.
_Avoid_: connection, peer, seat, lease

**Sequence**:
A frame's position among one session's transfers, which picks its receive slot. It differs
from the frame index whenever frames are skipped or pulled.
_Avoid_: index (for this)

**Budget**:
The most memory one publisher or subscription may use for its ring and records. Ring
depth is derived from it, never asked for.
_Avoid_: pinned budget, quota, memory limit

**Ring depth**:
The number of slots in a ring. For a packed ring, the most frames it can hold.
_Avoid_: credit window, queue depth

**Packed ring**:
The receive ring of a subscription to an opaque stream. It has no slots. Each frame is
placed directly after the one before it, and one that would cross the ring's end starts at
its front. Its size in bytes is what is left of the budget after the tables. The publisher
places each frame and states its position with the frame. The subscriber checks the position
and takes nothing from the order in which frames arrive.
_Avoid_: byte ring, variable ring, heap

**Borrow**:
How every batch is delivered. Its views refer to the receive ring directly, so holding
them holds receive slots.
_Avoid_: zero copy, borrowed frame

**Copy**:
A batch whose payload and records were copied into application-owned host memory. It
holds no receive slots and never affects credit.
_Avoid_: clone, detached batch, copied frame

**View**:
Anything that refers to a batch's memory. That is the batch itself, a NumPy array, a record
array or a DLPack tensor.
_Avoid_: alias, retention, borrow token

**Release**:
The point at which a batch's receive slots may be reused. Its last view is gone, and every
event recorded by its GPU views has completed.
_Avoid_: unpin, return

**Credit**:
A subscriber's permission for the publisher to reuse receive slots, given once those slots
are released. It is cumulative. In a packed ring it counts bytes as well as frames.
_Avoid_: ack, token, permit

**Quarantine**:
Memory and transport resources that are never reused, because nothing proved they are
safe. They are kept until the process exits and are counted.
_Avoid_: poisoned, zombie

### How a subscription ends

**Outcome**:
How a subscription ended, reported once after its last batch. It is end, failed or cancelled.
_Avoid_: end reason, terminal state, last error

**End**:
The outcome when the publisher finished publishing and the subscription received
everything its delivery entitles it to. For a puller, the set also has no missing frame.
_Avoid_: eof

**Failed**:
The outcome when the session ended without the subscriber asking. The publisher died, the
transport broke, or the subscription was evicted. Also a puller's outcome when its set has
missing frames, after it received all of its own.
_Avoid_: aborted

**Cancelled**:
The outcome when the subscriber closed the subscription, or a puller left its set, or the
device stopped early and the subscription received all that was published.
_Avoid_: interrupted

**Eviction**:
The publisher ending an every subscription that has held pressure longer than the
publisher allows (`PublisherLimits::pressure_timeout`). A timeout of zero never evicts. Of a
set, it ends the puller the device waits for. That is the puller that holds the range or, when
no puller has room for a range, the one longest without a frame. While `begin` waits for the
last instance, a session still owed frames is pressure; at begin's deadline the sessions still
owed are evicted whatever the timeout.
_Avoid_: kick

**Health**:
A sampled snapshot of a publisher's or subscription's counts and current pressure. It
never drives a decision.
_Avoid_: stats, metrics, counters

### GPU

**GPU batch**:
A batch whose payload is in GPU memory. Its records stay in host memory.
_Avoid_: device batch, CUDA batch

**GPU stream**:
A CUDA or ROCm stream on which the application orders GPU work.
_Avoid_: stream (alone), device stream

**GPU view**:
A scoped view of a GPU batch's payload for one GPU stream. When the scope ends, an event is
recorded on that stream, and the batch is not released until the event completes.
_Avoid_: device view, DLPack view

### Tango

**UCX commands**:
The Open and Close Tango commands of a device with a UCX stream. A subscriber finds
them by their markers, whatever the device names them.
_Avoid_: coordination channel, control channel, RPC

**Marker**:
The `tango-ucx/<major>` tag in a UCX command's type description.
_Avoid_: signature, magic
