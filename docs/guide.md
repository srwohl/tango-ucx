# How tango-ucx works

A guide to the source for engineers new to the project. It explains how the library is built,
in the order a frame travels. It also marks the places where the code is easy to misread.

## About this guide

**Audience.** This guide is for engineers who know C++ and who have not worked with UCX or
with this library. Readers should know classes, `std::shared_ptr`, threads and `std::atomic`.
Tango experience helps but is not required.

**Scope.** The guide covers the transport library under `src/`, its public headers under
`include/tango-ucx/`, and the Python package under `python/`. Decisions and their history are
in [the ADRs](adr/). Exact state machines are in [diagrams.md](diagrams.md). Each term in
**bold** is defined in the glossary, [CONTEXT.md](../CONTEXT.md), and has only that meaning.

**Chapter layout.** Each chapter has the same five parts. A chapter can be read alone or shown
as one or two slides.

1. *Summary.* The point of the chapter in two or three sentences.
2. *Picture.* One diagram.
3. *Detail.* How the mechanism works.
4. *In the code.* The files, types and functions concerned.
5. *Hard spot.* What is easy to get wrong, in a warning box. The
   [hard spots index](#hard-spots-index) lists all of them.

Code is named by file and function, never by line number. The references then survive edits.

**Reading order.** Chapters 1 to 3 give the overall shape. They are enough for a first
presentation. Chapters 4 to 8 follow the publisher. Chapters 9 to 11 cover the progress loop
and how sessions end. Chapter 12 is the subscriber. Chapters 13 and 14 cover error handling
and testing.

## Contents

1. [The problem and the two planes](#1-the-problem-and-the-two-planes)
2. [The source tree](#2-the-source-tree)
3. [Threads and ownership](#3-threads-and-ownership)
4. [One Engine, many instances](#4-one-engine-many-instances)
5. [Instance phases and the start fence](#5-instance-phases-and-the-start-fence)
6. [A frame on the publisher](#6-a-frame-on-the-publisher)
7. [Deliveries and room](#7-deliveries-and-room)
8. [Opaque streams, the packed ring and the source log](#8-opaque-streams-the-packed-ring-and-the-source-log)
9. [The progress loop and UCX callbacks](#9-the-progress-loop-and-ucx-callbacks)
10. [Open and Close requests](#10-open-and-close-requests)
11. [How a session ends](#11-how-a-session-ends)
12. [The subscriber](#12-the-subscriber)
13. [Rules for broken invariants](#13-rules-for-broken-invariants)
14. [Building, testing and checking](#14-building-testing-and-checking)

[Hard spots index](#hard-spots-index)

---

## 1. The problem and the two planes

**Summary.** A Tango device sometimes produces data much faster than Tango attributes can
carry. A detector can write gigabytes per second. tango-ucx gives the device a second path for
that data. Tango still handles discovery and control. UCX moves the frames.

```mermaid
flowchart LR
    subgraph D["Device process"]
        DEV["Device code"]
        PUB["Publisher"]
    end
    subgraph S["Subscriber process"]
        SUB["Subscription"]
        APP["Application"]
    end
    DEV -- "acquire, publish" --> PUB
    PUB == "UCX: frames" ==> SUB
    SUB == "UCX: Credit" ==> PUB
    SUB -- "Batch" --> APP
    PUB <-. "Tango: find, Open, Close" .-> SUB
```

**Detail.**

- **Tango** is a control system framework. A device exposes commands and attributes. Here
  Tango carries everything that happens once per subscription. That is finding the stream,
  reading its **description**, and the Open and Close commands. These messages are JSON
  documents.
- **UCX** (Unified Communication X) is a communication library. It picks the fastest transport
  between two processes. On one host that is shared memory. Across hosts it is RDMA or TCP.
  Here UCX carries everything that happens once per frame. That is the frames themselves, and
  the **Credit** that comes back.
- A **frame** is one payload together with its **record**. The record holds the frame index,
  the timestamp and the application fields. It travels with the payload, so a subscriber never
  needs Tango to interpret a frame.
- Memory is fixed when a publisher instance or a subscription is set up. A **budget** gives the
  most memory it may use. Ring depth is derived from the budget. Nothing is allocated per frame.
- A subscription chooses its **delivery** when it is opened. **Every** receives all frames, in
  order. **Latest** receives the newest frames there is room for. **Pull** shares the frames
  among a set of pullers.

**In the code.** The public C++ API is in `include/tango-ucx/ucx.h` for the transport and in
`include/tango-ucx/tango.h` for the Tango glue. The Python API is in `python/tango_ucx/`.

> [!WARNING]
> **Hard spot 0. No Tango call on a loop thread, and no frame through Tango.** The two planes
> stay separate. A Tango call from a progress loop breaks the latency the library promises. So
> does per-frame data sent through a Tango command. Both also break how failures are detected.

---

## 2. The source tree

**Summary.** The library has three layers. They are the transport in `src/transport`, the Tango
adapter in `src/tango`, and an optional CUDA runtime in `src/cuda`. The Python package wraps
the transport and makes its Tango calls through PyTango.

```mermaid
flowchart TB
    PY["python/tango_ucx<br/>(PyTango + _core.cpp)"]
    TG["src/tango<br/>device.cpp, subscribe.cpp"]
    TR["src/transport"]
    CU["src/cuda<br/>runtime.cpp (optional)"]
    UCX[("UCX")]
    PY --> TR
    TG --> TR
    TR --> UCX
    TR -. "GpuRuntime interface" .-> CU
```

**Detail.** `tools/check.py` enforces the layering. Transport code does not include Tango
headers.

| File | Responsibility |
|---|---|
| `transport/publisher.cpp` | The public `Publisher` and `Slot` API, and the handling of Open and Close for Tango |
| `transport/engine.cpp` | `Engine`, which holds the publisher's UCX context, worker, progress thread, control table and arena. It also makes the instances |
| `transport/instance.cpp` | `Pub`, one publisher instance. It holds slots, grants, routing, sends, sessions and their teardown |
| `transport/delivery.cpp` | The delivery units `EverySessions`, `LatestSessions` and `PullSet`. It also holds the only rules that read more than one of them |
| `transport/publisher.h` | Declarations of all the above. Fields are grouped by the thread that owns them |
| `transport/subscription.cpp` | `Sub`, the subscriber's loop. It receives frames, assembles batches, releases them and sends credit |
| `transport/batch.cpp` | The public `Batch`, `GpuView` and `Subscription` |
| `transport/tables.h` | Shared building blocks such as `Wake`, `IndexRing`, `ControlTable`, `Record`, `Quarantine`, `Rings` and the packed-ring arithmetic |
| `transport/memory.cpp`, `memory.h` | Sizing from the budget (`plan_publisher`, `plan_subscription`) and registered memory (`Region`) |
| `transport/ucp.cpp`, `ucp.h` | Thin wrappers over UCX, `ucp::Context` and `ucp::Worker` |
| `transport/wire.cpp`, `wire.h` | Message formats on both planes. The registry is in `tools/wire.txt` |
| `transport/topology.cpp` | CPU pinning (`ProgressCore`) and topology reports |
| `transport/idle.h` | How a loop with no work waits (`TANGO_UCX_IDLE`) |
| `tango/device.cpp` | The device side, with the UCX commands and attributes |
| `tango/subscribe.cpp` | The C++ subscriber side, with `every`, `latest` and `pull` |

**Suggested reading order.** Read `ucx.h` first. Then read `publisher.h` from top to bottom.
Then read `Engine::run` in `engine.cpp`. Last, read `Pub::grant_pass` and `Pub::route_next` in
`instance.cpp`.

---

## 3. Threads and ownership

**Summary.** Each publisher and each subscription has one progress loop thread. That thread
owns almost all state. Other threads reach it only through a few handoff structures. Each
field is labelled with the thread that writes it.

```mermaid
flowchart LR
    subgraph DP["Device process"]
        DT["Device threads<br/>acquire, publish"]
        TT["Tango threads<br/>Open, Close, attribute reads"]
        PL["Publisher loop<br/><code>tango-ucx-pub</code>"]
        PF["Prefault helper<br/>(new arena only)"]
    end
    subgraph SP["Subscriber process"]
        SL["Subscription loop<br/><code>tango-ucx-sub</code>"]
        AT["Application threads<br/>read, drop Batch, close"]
    end
    DT -- "grant ring (pop)<br/>posted flag (store)" --> PL
    TT -- "control table" --> PL
    PL -- "health copy" --> TT
    PF -- "poke" --> PL
    AT -- "released ring" --> SL
    SL -- "delivery queue" --> AT
```

**Detail.**

The rule is simple. **Each piece of state has one thread that may change it.** The table lists
each thread, what it does, and what it alone may change.

| Thread | What it does | What it alone may change |
|---|---|---|
| Publisher loop (`Engine::run`) | Hands out slots, sends frames, receives Credit, opens and closes sessions | The publisher's bookkeeping. That is the session table, which session gets which delivery, how many slots have been granted and sent, the next frame index and the UCX endpoints |
| Device thread (`Publisher::acquire`, `Slot::publish`) | Takes a slot, writes a frame into it, publishes it | Only the one slot it holds now. That is the payload, the application fields, and the length and timestamp |
| Tango thread (UCX commands, attribute reads) | Serves Open, Close and attribute reads for subscribers | Only its own request in the control table. It reads a health snapshot and never touches the bookkeeping |
| Subscription loop (`Sub::run`) | Receives frames, groups them into batches, sends Credit | The subscriber's bookkeeping. That is which receive slots are full, which are released, and how much has been credited |
| Application thread (`Subscription::read`, dropping a `Batch`) | Reads batches and lets go of them | Nothing shared. Dropping the last view of a batch puts the batch's number in a queue for the loop |

`publisher.h` marks each field of `Pub` and `Engine` with one of four labels. The table gives
their meaning in plain terms.

| Label in `publisher.h` | Meaning | Examples |
|---|---|---|
| *Fixed at setup* | Written once, before any other thread can see the object, and never changed. Any thread may read it. | `description`, `limits`, `instance_id`, `plan` |
| *Shared* | Built for use from several threads at once, through an atomic, a lock or a thread-safe queue. Each comment says how. | `phase`, `grants`, `log`, `health_copy` |
| *A slot and its record* | Belongs to the thread that holds that slot now. The device holds it between `acquire` and `publish`. The loop holds it the rest of the time. | `SourceSlot::publication`, the slot's payload and record |
| *The progress loop's own* | Read and written only by the loop thread. No other thread may even read it. | `rows`, `every`, `latest`, `pull`, `slots_granted`, `next_frame_index` |

The last group is the largest. It is the reason the loop needs no locks for most of its work.
No other thread ever looks at that state.

The handoff structures are in `tables.h` and `publisher.h`.

- **Grant ring** (`Pub::grants`, an `IndexRing`). The loop pushes the numbers of the slots it
  grants. A device thread pops one in `acquire`. The queue is lock-free. A thread that waits on
  it sleeps on a semaphore.
- **`SourceSlot::posted`**. The device sets this atomic flag when it publishes or cancels a
  slot. It hands the slot back to the loop.
- **`ControlTable`**. Tango threads queue Open and Close requests for the loop here. It has
  eight entries.
- **`HealthCopy`**. The loop writes a snapshot here, and other threads read it.
- **`Wake`**. Another thread uses it to end the loop's idle wait when it has made work.

**In the code.** `struct Pub` and `struct Engine` in `publisher.h` list their fields in the
four groups above. Methods are grouped the same way, by the thread that calls them.

> [!WARNING]
> **Hard spot 11. Reading a field from the wrong thread.** A field in the "loop's own" group
> may be read only on the loop. Reading it from a device or Tango thread is a data race. This
> is true even when the value looks stable. ThreadSanitizer finds such a race only when a test
> runs both sides at the same time. Run it with `pixi run test-tsan`. One known race is in
> `Sub::fail`. Before you touch a field, check which group it is in.

---

## 4. One Engine, many instances

**Summary.** A `Publisher` lives as long as its device. Inside it, an `Engine` keeps the
expensive UCX resources. Each run of the publisher with one description is a **publisher
instance** (`Pub`), made by `begin`. A device usually begins one instance per acquisition. A
finished instance may keep draining while the next one runs.

```mermaid
classDiagram
    direction LR
    class Publisher {
        public API
    }
    class Engine {
        UCX context and worker
        progress thread
        control table
        arena
        active instance
        draining instances
    }
    class Pub {
        instance_id, description
        source slots and records
        session rows
        every, latest, pull
    }
    Publisher *-- Engine
    Engine *-- "0..1 active" Pub
    Engine *-- "0..n draining" Pub
    Pub --> Engine : shared_ptr, released last
```

**Detail.**

- `Publisher(limits)` makes the `Engine`. The `Engine` holds the UCX context and worker, the
  progress thread and the control table. `Publisher(description, limits)` also calls `begin`.
- `begin(description)` finishes the active instance and makes a new one. The new instance has
  a new **instance ID**, and its frame index starts at 0. The call returns once the new
  instance is in place.
- The **arena** is the host memory that holds the source ring. It is kept across instances.
  The background section below explains it.
- A finished instance stays in `Engine::draining` until each of its sessions has been sent End
  and closed. Then its memory is released.

### Background. The arena

This section is background for readers new to RDMA-style memory. It can be skipped on a first
reading.

**The problem.** UCX can send a buffer with RDMA, or let another process read it through
shared memory, only after the memory is *registered* with UCX. For RDMA, registration pins the
pages. The operating system can then not move or swap them. Registration also gives the network
card a key with which to address them. Other transports have their own setup cost.

Linux also does not give a process real pages when it allocates memory. Each page is supplied
on its first write, through a *page fault* into the kernel.

For a source ring of several gigabytes, registration and page faults take far longer than one
frame period. If they happened on the progress loop during an acquisition, frames would wait
behind them.

**The solution.** The `Engine` does this work once and keeps the result. That result is the
arena. Each publisher instance places its source ring at the start of the arena. It does not
allocate its own.

```text
  arena (registered once, pages faulted in once, kept across instances)
  +--------------------------------------------+-----------------------+
  |  source ring of the active instance        |  unused               |
  +--------------------------------------------+-----------------------+
  ^ arena.base() = Pub::source_base
```

| Event | What happens to the arena |
|---|---|
| First `begin` | It is allocated and registered by `Region::allocate`, which calls `ucp_mem_map`. A helper thread then faults its pages in |
| `begin` with a ring that fits | It is reused as it is. There is no registration and no page fault |
| `begin` with a larger ring | It is replaced by a larger one. A helper thread faults that one in (`prefault`, `Engine::prefaulting`). The loop keeps serving the draining instances meanwhile |
| The previous instance is still sending 2 s after `begin` | That instance keeps the old arena (`Pub::kept_arena`) and releases it once it is done. The new instance gets a new arena |
| An instance is quarantined | It keeps its arena until the process exits, because UCX may still read it |

**Where it does not apply.** A GPU source ring (`PublisherLimits::gpu`) is GPU memory. Each
instance allocates it for itself, so there is no arena. A lent ring and a source log both live
in the arena like any other host source ring.

**Faulting in.** `prefault` in `engine.cpp` asks the kernel to supply every page at once with
`madvise(MADV_POPULATE_WRITE)`. If the kernel does not support that, it writes one byte to each
page instead.

**In the code.** `Engine::begin` runs on the caller's thread. `Engine::begin_pass` and
`Engine::make_instance` run on the loop. See also `Pub::quiet`, `Pub::done` and
`Pub::release_memory`. The decision record is
[ADR 0001](adr/0001-keep-ucx-resources-across-instances.md).

> [!WARNING]
> **Hard spot 7. Two lifetimes, one destruction order.**
> - `Pub::engine` is declared first so that it is destroyed last. An instance must not
>   outlive the worker its endpoints belong to.
> - `self_keep` on both types keeps an object alive while the loop still runs it.
> - The active instance may still not be quiet `k_close_ns` (2 s) after a `begin`. It then
>   takes the arena with it (`kept_arena`), and the next instance gets a new one.
>
> A change to the member order can free memory that UCX still sends from. So can releasing
> memory before `Pub::done`.

---

## 5. Instance phases and the start fence

**Summary.** An instance moves through four phases. They are Before, Started, Finishing and
Ended. Every and pull subscriptions must join before the start. A device can *fence* the start.
It then waits until a given number of them are ready.

```mermaid
stateDiagram-v2
    direction LR
    [*] --> Before: begin
    Before --> Started: ucx_start
    Before --> Finishing: finish
    Started --> Finishing: finish, or the next begin
    Finishing --> Ended: every granted slot routed
    Ended --> [*]: sessions closed
```

**Detail.**

- **Before.** Sessions join, and no slot is granted.
- **Started.** Slots are granted. Latest subscriptions may still join. Every and pull are
  refused, because they would have missed frames.
- **Finishing.** Grants the device has not taken yet are taken back (`Pub::unissue_grants`).
- **Ended.** Only the loop sets this phase, once every granted slot is routed. End is then sent
  to each session.
- `ucx_start(every, deadline)` is the **start fence**. It waits until at least `every` every
  sessions and pullers are ready. Then it starts the instance. It returns false at the
  deadline. It reads `Pub::holding`, which the loop updates as sessions join and leave.

**In the code.** See `InstancePhase` in `publisher.h`, `Publisher::ucx_start` in
`publisher.cpp`, and `Pub::count_holding`.

> [!WARNING]
> **Hard spot 6. One atomic, changed only by compare-and-swap.** `InstancePhase` keeps the
> phase and a "was started" bit in one `std::atomic<uint8_t>`. Every change is a single
> compare-and-swap. A `ucx_start` and a `finish` that race can then not both succeed. The
> phase also never moves backwards. Two separate fields would reopen that race. So would a
> plain store anywhere outside `end()`.
>
> **Integration hazard.** The fence blocks its caller. The caller may hold a lock that the
> device's Open command also needs. Open can then not run, and the fence waits until its
> deadline. The Python GIL is one such lock, when Open is a Python command. The device must
> wait without that lock.

---

## 6. A frame on the publisher

**Summary.** A frame passes through two hands. First the loop **grants** a free source slot.
The device then **acquires** it, fills it and **publishes** it. Last, the loop **routes** it.
Routing gives the frame its frame index and sends it to each recipient. The slot is free again
once every send has completed.

```mermaid
sequenceDiagram
    participant D as Device thread
    participant G as Grant ring
    participant L as Publisher loop
    participant U as UCX
    L->>L: grant_pass: free slot, room reserved
    L->>G: push slot number
    D->>G: acquire: pop slot number
    D->>D: write payload and fields
    D->>L: publish: posted = true, wake
    L->>L: route_next: in grant order
    L->>L: frame index, timestamp into record
    L->>U: send Frame to each recipient
    U-->>L: on_send: completion
    L->>L: last send done: slot Free
```

**Detail.**

- **Grant** (`Pub::grant_pass`). For each free slot, the loop asks the delivery units a
  question. Does every session that must receive the next frame have room for it? This is
  `Pub::reserve_grant`. If one session has no room, the grant waits. This wait is
  **pressure**. It is how a slow every subscriber slows the device down instead of losing
  frames.
- **Acquire** (`Pub::take_slot`). The device pops a slot number from the grant ring. If there
  is none, it waits until its deadline.
- **Publish** (`Pub::publish_slot`). The device fills in `SourceSlot::publication`. That is the
  length, the timestamp and the source offset. Then it sets `posted`. A `Slot` destroyed
  without being published is cancelled (`Pub::cancel_slot`). A cancelled slot is still posted,
  but it uses no frame index.
- **Route** (`Pub::route_next`). The loop takes slots strictly in grant order, through the
  `order` array. A slot posted early waits for the slots granted before it.
- **Send** (`Pub::route_frame`, `Pub::send_frame`). The loop sends one UCX active message per
  recipient. The payload is sent directly from the source slot.
- A **lent ring** (`lend_source`) is a special case. Its slots have no memory of their own. The
  device publishes from one of its own buffers with `Slot::publish_from`. The publisher calls
  the device's `done` once the last send of that buffer completes (`Pub::hand_back`).

**In the code.** See `SourceSlot`, `SourceSlot::Publication`, `Pub::grant_pass`,
`Pub::take_slot`, `Pub::publish_slot`, `Pub::post`, `Pub::route_pass`, `Pub::route_next` and
`Pub::route_frame`. The state machine is in [diagrams.md §8](diagrams.md#8-source-slot-states).

> [!WARNING]
> **Hard spot 1. The `posted` handoff.** Ownership of a slot moves between threads through one
> atomic flag. The device writes `publication` first and stores `posted` last. The loop loads
> `posted` first, with acquire ordering, and reads `publication` after it. The store is
> sequentially consistent because `Wake` needs that ordering too. Chapter 9 explains why. If a
> write moves after the store, or a read moves before the load, the loop can send a half-written
> frame. The loop also clears `publication` before it pushes the grant. The device then never
> sees old fields.

---

## 7. Deliveries and room

**Summary.** Each delivery has its own unit. The units are `EverySessions`, `LatestSessions`
and `PullSet`. Room in a subscriber's ring is never stored as a count. It is worked out from
two positions that only increase. One is the number of frames sent. The other is the number of
frames credited back.

```text
    credited          sent
       |-- unreleased --|-- reserved --|---- free ----|
       |<------------------- depth ------------------>|
```

**Detail.**

- `SessionRing` holds `sent` and `credited` for one session. A packed ring also has the same
  two positions in bytes. The frames between the two positions are in flight, or held by the
  subscriber's application.
- *Reserved* room is the room promised to grants that are not yet routed. It is derived and
  never stored. For an every session it is `Pub::outstanding()`, the number of grants not yet
  routed. For a puller it is the number of grants in the ranges it holds (`PullSet::reserved`).
- **Every.** Each every session takes every frame and gates every grant
  (`EverySessions::blocking`).
- **Latest.** A latest session takes a frame only if three things hold. It has room now. It has
  nothing in flight. Its `max_rate` interval has passed. This is `LatestSessions::takers`. If
  any of the three fails, the frame is a **skip**. A skip is counted and is never an error.
  Latest never gates a grant. In a source log, latest sessions are also skipped when no copy is
  free (chapter 8).
- **Pull.** The frames are divided into **ranges** of consecutive frame indices. Each range
  goes to one puller. A puller with no room when its turn comes is passed over
  (`PullSet::take_range`).
- `Pub::reserve_grant` fixes the order of the gates. The every sessions come first, then the
  pull set. The pull set may hand out a range as it answers, so it must be asked last.
- `delivery.cpp` holds the only functions that read more than one unit. They are
  `join_delivery`, `leave_delivery`, `recipients`, `admit`, `blocks` and `reserve_grant`.

**In the code.** `SessionRing`, `EverySessions`, `LatestSessions` and `PullSet` are declared in
`publisher.h`. Their methods are in `delivery.cpp`. The decision record is
[ADR 0002](adr/0002-one-unit-per-delivery-with-positions.md).

> [!WARNING]
> **Hard spot 2. Never add a second ledger.** Room is derived from `sent`, `credited` and the
> grants not yet routed. A new code path might keep its own count of free or reserved slots.
> That count can drift from the positions. The device may then wait for ever, or a ring may be
> overrun. Change a position instead of adding a count. Deriving room protects against a stale
> count. It does not protect against calling things in the wrong order. A wrong order still
> gives a wrong decision.

> [!WARNING]
> **Hard spot 5. Pull ranges are keyed on the frame index.** A cancelled slot uses no frame
> index. Every later grant therefore moves down by one. A range can then end at a different
> slot than expected. `range_pullers_` is a ring indexed by `frame_index / range % size`. A
> puller may leave with frames still in its ring. Those frames become **missing**, and every
> puller of the set then fails at End. The `TODO(pull-loss)` on `PullSet::route` describes the
> open choice.

---

## 8. Opaque streams, the packed ring and the source log

**Summary.** An **opaque stream** carries frames of different sizes, such as compressed
images. Two structures place such frames end to end instead of in fixed slots. On the
subscriber it is the **packed ring**. On the publisher it is the **source log**. Frame sizes
differ, so an opaque stream checks room when a frame is routed. It does not check when the slot
is granted.

```text
  packed ring of 100 bytes   [ f3 ][ f4 ]........[  f1  ][  f2  ]
                             ^ f3 did not fit before the end.
                               It starts at the front. The
                               skipped bytes count as f3's.
```

**Detail.**

- `place(end, bytes, ring)` in `tables.h` says where a frame of `bytes` starts. `end` is the
  position where the previous frame ended. A frame that would cross the end of the ring starts
  at the front instead. The bytes it skips belong to that frame.
- `ring_room(used, grants, max, ring)` asks whether `grants` more frames of at most `max` bytes
  fit after `used`. It allows for the bytes one wrap may skip.
- The publisher places each frame and sends its position with it. The subscriber checks the
  position. It takes nothing from the order in which frames arrive.
- **Source log** (`SourceLog`). The device claims a frame's real size when it acquires, with
  `acquire(deadline, bytes)`. Every opaque acquire gives a size. Claims lie end to end in *claim
  order*. The loop routes frames in claim order. It releases their bytes oldest first
  (`Pub::release_log`).
- **Latest copies.** Release is in order, so one slow send would hold every frame behind it. A
  latest session is therefore sent a copy. Two copies of the maximum follow the log in the same
  memory (`PublisherPlan::copy_count`). The loop copies a frame into a free copy once and sends
  it to all latest sessions that take the frame (`Pub::route_frame`). With no copy free, they
  skip the frame. A copy is free again when its sends complete (`Pub::copy_sends`). A latest
  session that asks for no rate takes at most one frame every 10 ms (`k_latest_interval_ns`).
  That bounds the copy cost on the loop.
- A claim that must wait for room waits in a queue (`SourceLog::waiting`). Only the first claim
  in the queue may take room. A large claim is then never overtaken by smaller ones.
- An opaque frame waits at routing until each every session and its puller have room for its
  bytes (`Pub::admit`). While it waits, `route_blocked` names the session it waits for.

**In the code.** See `place` and `ring_room` in `tables.h`, `SessionRing::fits_now`,
`SessionRing::bytes_free`, `SourceLog`, `Pub::claim`, `Pub::release_log`, `Pub::admit` and
`Pub::route_frame`. The
decision record is [ADR 0006](adr/0006-room-checked-at-routing-and-a-source-log.md).

> [!WARNING]
> **Hard spot 3. Wrap arithmetic.** Positions are byte counts that only increase. The offset in
> the ring is `position % ring`. A frame that wraps uses the skipped tail as well as its own
> bytes. Mistakes here are off-by-one errors. They show up only for some frame sizes. Change
> these functions only together with the property tests in `test_opaque.cpp`.

> [!WARNING]
> **Hard spot 4. Routing order is claim order, not grant order.** In a source log the device
> writes `order[]` as it claims, under `SourceLog::m`. It then stores `claims` with release
> ordering. The loop reads `claims` with acquire ordering before it reads `order[]`. A claim
> may time out. It still takes its place in that order, as a cancelled slot with no bytes. The
> loop can then take it back.

---

## 9. The progress loop and UCX callbacks

**Summary.** Each publisher and each subscription has one loop thread. The loop runs the same
passes in a fixed order. It calls UCX to make progress. It waits only when a whole pass found
no work.

```mermaid
flowchart TB
    A["control_pass<br/>Open, Close"] --> B["begin_pass<br/>make the next instance"]
    B --> C["route_pass<br/>active, then draining"]
    C --> D["worker->progress()<br/>UCX completions and messages"]
    D --> E["grant_pass, retire_pass<br/>active; retire_pass draining"]
    E --> F["remove done instances"]
    F --> G["timer_pass<br/>each 1 ms: health, eviction"]
    G --> H{"work?"}
    H -- yes --> A
    H -- no --> I["Wake::park, wait on fd<br/>or UCX event, unpark"]
    I --> A
```

**Detail.**

- The publisher loop is `Engine::run`. The subscriber loop is `Sub::run`.
- `worker->progress()` is where UCX runs completion callbacks (`Pub::on_send`,
  `Pub::on_control`). It also runs message handlers, for Credit and for endpoint errors. All of
  them run on the loop thread, inside that call.
- `Idle` decides when to wait. By default the loop polls for 200 µs after its last work. Then
  it sleeps. `TANGO_UCX_IDLE` changes this.
- `Wake` makes sure no wake-up is lost. The loop stores `parked` and then checks for work. A
  thread that makes work stores it and then reads `parked`. All four operations are
  sequentially consistent. At least one side therefore sees the other.

**In the code.** See `Engine::run`, `Sub::run`, `Wake`, `Idle` in `idle.h`, and
`PublisherOperations` in `publisher_operations.h`.

> [!WARNING]
> **Hard spot 8. Callbacks run inside `progress()`.** A send-completion or error callback may
> change a session, retire a row or free a slot. It can do this while the loop is between two
> of its own steps. Code that keeps a reference into the session table across
> `worker->progress()` must check the state again afterwards. The UCX 1.22 sources show two
> facts. A completion callback runs at most once. It never runs when the operation completed at
> once. That is why `on_send` asserts instead of guarding against a second call.

---

## 10. Open and Close requests

**Summary.** A subscriber opens a session by calling the device's Open command. The Tango
thread that serves the command does not touch publisher state. It places the request in the
`ControlTable`, wakes the loop and waits for the reply.

```mermaid
stateDiagram-v2
    direction LR
    [*] --> Free
    Free --> Filling: claim (caller)
    Filling --> Posted: request written
    Posted --> Taken: drain (loop)
    Posted --> Free: caller timed out first
    Taken --> Replied: reply (loop)
    Taken --> Abandoned: caller timed out
    Replied --> Free: caller read reply
    Abandoned --> Free: loop replies, nobody reads
```

**Detail.**

- The table has eight entries. When all of them are in use, a call returns `busy`.
- The loop handles posted entries in `Engine::control_pass`. An Open goes to the active
  instance, which checks the instance ID. A Close goes to the instance that owns the session.
  That may be a draining instance.
- The subscriber finds the Open and Close commands by their **marker**. The marker is
  `tango-ucx/<major>` in the command's type description. The device may give the commands any
  name.

**In the code.** See `ControlEntry` and `ControlTable` in `tables.h`, `Engine::control_pass`,
`Pub::open`, `Pub::close` and `src/tango/device.cpp`.

> [!WARNING]
> **Hard spot 12. A reply nobody waits for.** A caller that times out leaves its entry in one
> of two states. If the entry is still *Posted*, the caller frees it. If it is *Taken*, the
> caller marks it *Abandoned*, and the loop frees it when it replies. An Open whose caller gave
> up has already made a session. The loop retires that session with `RetireCause::Abandoned`.
> A change to the entry states must keep these two cases apart. Otherwise an entry leaks, or a
> reply reaches the next caller.

---

## 11. How a session ends

**Summary.** A session leaves through one path. It **retires**. The cause decides whether End
is sent and with which reason. The UCX endpoint is then flushed and closed. If that does not
finish in time, the instance's memory is quarantined.

| Cause (`RetireCause`) | End sent | Reason | Counts as failed |
|---|---|---|---|
| `CloseCommand`, `Abandoned` | no | closing | no |
| `TransportFailed` | no | closing | yes |
| `Protocol`, `SourceFailed` | yes | protocol | yes |
| `Evicted` | yes | evicted | yes |
| `InstanceClosing` (publisher destroyed, or the next `begin`) | yes | closing | no |

**Detail.**

- `Pub::retire` marks the row Retiring and removes it from its delivery unit.
- `Pub::retire_pass` then takes each retiring row through four steps. It sends End if End is
  due and nothing is in flight. It flushes the endpoint. It closes the endpoint with
  `UCP_EP_CLOSE_FLAG_FORCE`. Last, it frees the row.
- A row may still not be closed after `k_close_ns` (2 s). It is then closed at once, whatever
  is still in flight. If it is still not closed after another `k_quarantine_ns` (1 s), the
  instance is **quarantined**. Its memory is kept until the process exits, because nothing
  proves that UCX no longer reads it.
- **Eviction.** An every session or puller may hold pressure longer than
  `PublisherLimits::pressure_timeout`. It is then retired as `Evicted`. A timeout of 0 never
  evicts.

**In the code.** See `SessionState`, `EndNotice`, `Teardown` and `RetireCause` in
`publisher.h`, and `retirement()` in `instance.cpp`. See also `Pub::retire`,
`Pub::retire_pass`, `Pub::start_teardown`, `Pub::timer_pass` and `Quarantine` in `tables.h`.
The state machine is in [diagrams.md §6](diagrams.md#6-session-states).

> [!WARNING]
> **Hard spot 9. Endpoint teardown.** The close is always forced, after a flush. UCX 1.22
> keeps an endpoint alive after a graceful close while the subscriber is still connected. It
> stays alive until its worker is destroyed. The worker lives as long as the publisher (ADR
> 0001). Graceful closes therefore leaked endpoints and memory mappings across acquisitions.
> Do not change the close back to a graceful one.

---

## 12. The subscriber

**Summary.** The subscriber receives frames into a fixed **receive ring**. It groups them into
**batches** and hands them to the application. The application then drops its last view of a
batch. The batch's slots are then **released**. The subscriber sends **Credit** so that the
publisher can reuse them.

```mermaid
flowchart LR
    R["Frame arrives<br/>on_recv"] --> L["Landed<br/>in its slot"]
    L --> A["assemble<br/>batch full, max_wait,<br/>ring full, or End"]
    A --> Q["delivery queue<br/>latest: replaces unread"]
    Q --> APP["Application<br/>read, views"]
    APP -- "last view gone<br/>Rings::release" --> RP["release_pass<br/>GPU event done?"]
    RP --> CP["credit_pass<br/>contiguous from credited"]
    CP --> C(["send Credit<br/>cumulative"])
```

**Detail.**

- The **sequence** of a frame is its position among this session's transfers. It picks the
  receive slot, as `sequence % ring_depth`. It differs from the frame index whenever frames are
  skipped or pulled.
- A batch **borrows** the ring. Its NumPy arrays, its DLPack tensors and the `Batch` itself all
  point into receive memory. `Batch::copy()` makes an independent host copy.
- The last view of a batch may be dropped on any thread. `Rings::release` then pushes the
  batch number to the `released` ring and wakes the loop.
- A GPU view records an event on the application's GPU stream. The batch is released only when
  that event has completed (`Rings::event_wait`).
- `Sub::credit_pass` moves `credited` forward over consecutive released sequences only. One
  Credit message is in flight at a time. It carries the newest cumulative count.

**In the code.** See `Sub`, `Rings` and `BatchRow` in `tables.h`, `Sub::assemble`,
`Sub::deliver`, `Sub::release_pass`, `Sub::credit_pass`, and `Batch` in `batch.cpp`. The state
machines are in [diagrams.md §7 and §9](diagrams.md#7-subscription-states).

> [!WARNING]
> **Hard spot 10. One held view stops the stream.** Credit is cumulative. It moves forward only
> over consecutive released sequences. The application may keep one batch, for example as a
> NumPy view stored in a list. That one batch then holds back the credit for every frame after
> it. For an every subscription, this becomes pressure on the device. A GPU event that fails
> leaves its slots held for ever. The subscription then fails, and its ring is quarantined.

---

## 13. Rules for broken invariants

**Summary.** Sometimes something that must hold does not. The response depends on whose fault
it is. The rule is written once, above `count_down` in `publisher.h`.

| Fault | Response |
|---|---|
| The device misuses the API, for example by publishing twice or using the wrong kind of slot | Throw. The device's call fails |
| A subscriber breaks the protocol, for example with too much Credit or a rejected send | Retire that session with `RetireCause::Protocol`. The others continue |
| A bug in the publisher itself | `assert`. A release build does nothing |

There is one exception. Some counts must reach zero before the loop can go on. They are
decremented with `count_down`. It never goes below zero, even in a release build. A count that
wrapped below zero would leave the loop waiting for good.

> [!WARNING]
> **Hard spot 13. Picking the wrong response.** Throwing on a subscriber's mistake would let one
> bad subscriber fail the device's call. Asserting on device misuse would let a release build
> go on in an unknown state. Decide whose fault a new check catches before you choose.

---

## 14. Building, testing and checking

**Summary.** All commands run through Pixi. Tests check the public contract through the
public API. Many are property tests over random scenarios. They do not check internals.

| Command | Purpose |
|---|---|
| `pixi run build` | Configure and build into `build/` |
| `pixi run test` | C++ unit, UCX, Tango, Python and install tests |
| `pixi run test-python` | The Python suite only |
| `pixi run test-tsan` | ThreadSanitizer build and tests |
| `pixi run test-asan` | AddressSanitizer build and tests |
| `pixi run check` | Public names against `tools/*.txt` and the glossary, the wire registry, and the layering |
| `pixi run build-profile` | Optimized build with symbols and frame pointers |
| `pixi run -e gpu test-gpu` | GPU tests. They need the GPU environment and a driver |

**Detail.**

- `tests/transport/test_delivery.cpp` holds the delivery contract test. It runs random
  scenarios of joins, credits and failures. It checks each against what each delivery
  promises.
- `tests/transport/test_opaque.cpp` covers packed rings and the source log. It includes a
  random property test with four device threads.
- `tests/transport/playout_eiger.cpp` is a tool you run by hand, not a test. It replays an
  EIGER2 16M load. Build it with `pixi run build-profile` first.
- Update `tools/wire.txt` before you change the wire format. `check` fails otherwise.

> [!WARNING]
> **Hard spot 14. Timing-sensitive tests.** Some tests depend on `max_wait` and on thread
> scheduling. A failure that appears once in many runs is usually a real ordering problem. It
> is rarely noise. Repeat the suite before and after a change to the loop or to the delivery
> units, for example with `ctest --repeat until-fail:50 -R pull`.

---

## Hard spots index

| # | Hard spot | Where | Chapter |
|---|---|---|---|
| 0 | No Tango call on a loop thread, and no frame through Tango | The whole library | [1](#1-the-problem-and-the-two-planes) |
| 1 | The `posted` handoff and its memory ordering | `SourceSlot`, `Pub::post`, `Pub::route_next` | [6](#6-a-frame-on-the-publisher) |
| 2 | Room is derived from positions. Never add a counter | `SessionRing`, `Pub::has_room`, `PullSet::reserved` | [7](#7-deliveries-and-room) |
| 3 | Packed-ring wrap arithmetic | `place`, `ring_room`, `SessionRing::fits_now` | [8](#8-opaque-streams-the-packed-ring-and-the-source-log) |
| 4 | The source log routes in claim order | `Pub::claim`, `Pub::routable`, `Pub::release_log` | [8](#8-opaque-streams-the-packed-ring-and-the-source-log) |
| 5 | Pull ranges are keyed on the frame index, and frames can go missing | `PullSet` | [7](#7-deliveries-and-room) |
| 6 | The instance phase is one compare-and-swap atomic, and the start fence must not hold the caller's locks | `InstancePhase`, `Publisher::ucx_start` | [5](#5-instance-phases-and-the-start-fence) |
| 7 | Engine and instance lifetimes, and the destruction order | `Pub::engine`, `self_keep`, `Engine::begin_pass` | [4](#4-one-engine-many-instances) |
| 8 | UCX callbacks run inside `progress()` | `Pub::on_send`, `Pub::on_control` | [9](#9-the-progress-loop-and-ucx-callbacks) |
| 9 | The endpoint close is forced after a flush, then quarantine follows | `Pub::retire_pass`, `Pub::start_teardown` | [11](#11-how-a-session-ends) |
| 10 | One held view stops the credit | `Sub::credit_pass`, `Rings::release` | [12](#12-the-subscriber) |
| 11 | A field read from the wrong thread | Field groups of `struct Pub` and `struct Engine` | [3](#3-threads-and-ownership) |
| 12 | Abandoned control requests | `ControlTable::call`, `ControlTable::reply` | [10](#10-open-and-close-requests) |
| 13 | Throw, retire or assert | `count_down` and the rule above it | [13](#13-rules-for-broken-invariants) |
| 14 | Timing-sensitive tests | `tests/transport/` | [14](#14-building-testing-and-checking) |
