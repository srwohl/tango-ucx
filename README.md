# tango-ucx

A bulk data plane for Tango devices, with C++ publishing and C++/Python subscriptions.
Tango carries discovery and control. UCX carries frames between processes on the same
host or across the network. Payloads can reside in host or CUDA memory.

Use it to send high-rate detector arrays or compressed frames to processing, archival
and live-view applications. Each frame carries its index, acquisition timestamp and
application fields, so interpreting it needs no Tango round trip. Memory budgets bound
the transport rings, and delivery modes let each application receive every frame,
keep up with the newest frames or share work with other subscribers.

New to the code? Start with [How tango-ucx works](docs/guide.md).

## Build

Install Pixi 0.55 or later, then run these commands from this checkout.

```sh
pixi run build
PYTHONPATH=build/python pixi run python -c 'import tango_ucx'
```

`build` also configures CMake. The Linux environment provides a C++20 compiler, CMake,
UCX >=1.21, cppTango/PyTango >=10, Python >=3.11, pybind11 and nlohmann_json >=3.12.
The Python package is built in `build/python/tango_ucx`.

CUDA source and receive support needs the GPU environment and a compatible NVIDIA driver.

```sh
pixi run -e gpu build-gpu
PYTHONPATH=build-gpu/python pixi run -e gpu python -c 'import tango_ucx'
```

The GPU environment uses CUDA 12.9 and CuPy >=14, with its own `build-gpu/` tree.

## Subscribe from Python

The Tango device must expose a tango-ucx publisher. Pass its name or an existing
PyTango `DeviceProxy` to `subscribe()`, with the delivery you need.
This example subscribes to an array stream that is already publishing.

```python
import tango_ucx

with tango_ucx.subscribe(
    "example/detector/1", delivery=tango_ucx.Delivery.LATEST, budget="64MiB", batch=8
) as subscription:
    for batch in subscription:
        print(batch.array.shape, batch.records)
```

Run a script with `PYTHONPATH=build/python pixi run python subscriber.py`.

| Delivery | Use for | Joining and pressure |
|---|---|---|
| `EVERY`, the default | Archival or processing that requires every frame, in order | Join before start. A full receive ring applies pressure |
| `LATEST` | Live views that can skip frames | Join at any time. Frames without receive room are skipped |
| `PULL`, with a `range` | Sharing processing among a set of pullers | Join before start. Each frame goes to one puller, a range at a time |

C++ has the same in `tango.h`: `subscribe(proxy, {.delivery = Delivery::Pull, .range = 8})`.

For every and pull, enable `PublisherLimits::allow_every` in the device, join all
subscriptions, then start acquisition through the device's application command.
All pullers use the same range. A range is a whole number of batches that fits each receive ring.
If no puller has room for a range, the set applies pressure.

`budget` accepts a positive byte count or a size such as `"256MiB"`. Ring depth is
derived from it. `batch` limits frames per batch, and `max_wait` limits the wait to
fill a batch. Latest also accepts `max_rate` in frames per second.
Async iteration and callback delivery are available on the same subscription.
Iteration raises `tango_ucx.Failed` on failure. `outcome` and `health()` report how it ended.

With `follow=True` a subscription goes on from series to series of the device. Iterating it
reads one series, and `next(timeout)` moves to the next, or returns `False` when none came:

```python
with tango_ucx.subscribe("example/detector/1", follow=True) as subscription:
    while True:
        for batch in subscription:
            save(batch)
        if not subscription.next(timeout=60):
            break
```

### Payloads and ownership

Array streams expose read-only NumPy payloads through `batch.array`. Opaque streams
carry bytes unchanged, with a separate length for each frame. This example prints each length.

```python
with tango_ucx.subscribe("example/compressed/1", delivery=tango_ucx.Delivery.LATEST) as subscription:
    for batch in subscription:
        for frame in range(batch.frames):
            print(batch.payload(frame).nbytes, batch.records[frame])
```

`batch.records` is a read-only host array for either kind of stream. Batches and their
views borrow receive memory. Holding a batch, NumPy view or DLPack tensor holds its
receive storage. Use `batch.copy()` for an independent host copy when processing needs
to retain data. Release borrowed views promptly so the publisher can reuse the storage.

### Retained parts

A device may declare retained parts beside its frames: a flat field, a mask or a run's
results. Each part is an array, or bytes up to a maximum. The device writes a part whenever it
changes, and each session receives it before the first frame that names it. A frame names the
revision of each part that was in effect when the frame was published.

```python
mask = batch.part("mask", frame)  # read-only NumPy array in the part's element and shape
revision = batch.part_revision("mask", frame)  # changes when the device writes the mask
```

A part written after the last frame, such as a run's results, is named by no frame. Each session
still receives the newest revision of every part before End, and once the series has ended with
End, `subscription.part("results")` returns it as a read-only copy.

On the device side, the parts go in `Description::parts`, and `Publisher::write_part` writes
one. `ucx_start` refuses to start while a declared part has never been written. A following
subscription keeps the parts it holds across `next`.

| Python `memory` option | Receive path | Application access |
|---|---|---|
| `"host"` (default) | Host memory | NumPy arrays or per-frame bytes |
| `"cuda:N"` | GPU N | `batch.gpu_view(stream)` with DLPack or per-frame GPU pointers |
| `"pinned:N"` | Page-locked host memory for uploads to GPU N | Queue uploads, then call `batch.release_after(stream)` |

GPU view completion events protect receive storage until queued GPU reads finish.
Pinned receive waits for recorded upload completion and for host views to be released.
GPU-over-TCP receive requires `allow_gpu_over_tcp=True`.
For complete programs and CUDA stream handling, see the
[GPU examples](https://github.com/srwohl/tango-ucx-gpu-examples) and their
[tomography pipeline](https://github.com/srwohl/tango-ucx-gpu-examples/tree/master/tomography).

## Publish from a Tango device

The public C++ interfaces are [ucx.h](include/tango-ucx/ucx.h) and
[tango.h](include/tango-ucx/tango.h). A device integrates them in six steps.

1. Register `install_ucx_commands()` and `install_ucx_attributes()` with its Tango class.
2. Construct a `Publisher` with `PublisherLimits` when the device is created, and
   `attach_publisher()` it to the device. Set `allow_every` if every delivery or pull is
   needed. The publisher keeps its UCX resources for the life of the device. A subscription
   that follows counts once in `max_sessions`: each series has its own sessions.
3. For each acquisition, call `begin(description, deadline)`. This starts a new publisher
   instance, with a new instance ID and frame indices from 0. A `begin` finishes the previous
   instance, which closes its sessions after their End. It waits for the sessions still owed
   frames, and at the deadline evicts them. `Publisher(description, limits)` constructs and
   begins in one step.
4. Let subscriptions join, then call `ucx_start()` when acquisition starts. To wait for the
   every subscriptions and pullers first, call `ucx_start(count, deadline)`. It starts once
   that many are ready. At the deadline it returns false without starting.
5. `acquire()` a source slot, fill its payload and application fields, and publish it. An
   opaque stream's acquire gives the frame's size.
   An unavailable slot means the application must wait, buffer or stop.
6. Call `finish()` when publishing ends. Detach the publisher before destroying it.

For array streams, set element type and shape. For opaque streams, use `Element::Bytes`,
an empty shape and `max_payload_bytes`, then `publish_bytes(actual_length)` for each slot.
An opaque stream acquires with `acquire(deadline, bytes)`. Its host source is a source log, and
the claim takes only `bytes` of it. Latest subscriptions are sent a copy of each frame they take,
so a slow viewer holds no bytes of the log. Unless they ask for a `max_rate`, they take at most
one frame every 10 ms.

Set `PublisherLimits::lend_source` when the device already has its own buffers, such as a
camera's grab buffers. `lent_ring()` returns that memory, registered with UCX. The device
publishes each slot from one of its buffers with `Slot::publish_from(buffer, done)`, and
`done` runs once no session still reads the buffer. A lent ring is host memory only.

Set `PublisherLimits::gpu` to publish from CUDA source slots and queue writes on the
GPU stream supplied to the slot.

A start that blocks (`ucx_start(count, deadline)`) must not hold a lock that the device's Open
command also needs. In a device whose Open runs as Python, the Python GIL is such a lock.

### Install for another project

A downstream Pixi workspace with `preview = ["pixi-build"]` can build the CPU package
from a `tango-ucx` checkout:

```toml
[dependencies]
tango-ucx = { path = "../tango-ucx" }
```

To opt in to CUDA on Linux x86-64, use this source dependency **instead** (a driver that
supports CUDA 12.9 is required at runtime):

```toml
[dependencies]
tango-ucx-gpu = { path = "../tango-ucx/packages/tango-ucx-gpu" }
```

Both packages install the same CMake package and Python module. Put the CPU and CUDA
variants in separate environments; do not install them together. A C++ application
building kernels also needs a CUDA compiler and development libraries in its build environment.

For a manual CMake install:

```sh
pixi run cmake --install build --prefix "$PWD/stage"
```

Configure the application with `-DCMAKE_PREFIX_PATH=/path/to/stage`. Then link the installed
target as shown.

```cmake
find_package(tango-ucx CONFIG REQUIRED)
target_link_libraries(my_device PRIVATE tango-ucx::ucx)
```

For CUDA applications, install `build-gpu`, link `tango-ucx::cuda`, and include its
runtime registration objects with
`target_sources(my_device PRIVATE $<TARGET_OBJECTS:tango-ucx::cuda>)`.
The Python package installs under `lib/pythonX.Y/site-packages` in the prefix.
Add that directory to `PYTHONPATH` and use the Python version that built the extension.

## Placement and network selection

Set `PublisherLimits::progress_cpu` or `SubscriptionOptions::progress_cpu` to pin an
instance's progress thread before UCX and ring setup. Python accepts
`tango_ucx.subscribe(proxy, progress_cpu=6)`. The default `-1` inherits affinity.

The CPU must be allowed to the creating thread, affinity must be settable, and sysfs
must identify its SMT siblings. Explicit assignments reserve the whole physical core
within the process until the progress thread exits, including after setup failure.
Unpinned threads and other processes can still use those cores. Give separate
device-server processes disjoint CPU pools and choose NIC-local CPUs using the topology
report. Pinning preserves the memory policy. Ring NUMA placement still needs checking.

Set `PublisherLimits::net_devices` or `SubscriptionOptions::net_devices` to select UCX
network devices per instance, such as `"mlx5_0:1"` or `"mlx5_0:1,mlx5_1:1"`.
Python accepts `tango_ucx.subscribe(proxy, net_devices="mlx5_0:1")`.
The empty default inherits UCX environment/default selection. The selector overrides
`NET_DEVICES` in that instance's UCX context without changing the process environment.
UCX chooses transports and rails. Shared-memory transports remain available.
Device selection does not reserve bandwidth.

## Health and CPU use

Publisher and subscription `health()` include counts, pressure, failures, negotiated
transports and a `topology` snapshot (`Health::topology` in C++). Frame and slot counts
are sampled about once per millisecond of progress. Subscription setup, Ready and
outcome changes update immediately. Topology is sampled at setup and when an endpoint is made
or closed, so a progress thread that is not pinned may have moved since.

| Topology field | Meaning |
|---|---|
| `cpu`, `numa_node` | Last sampled progress-thread CPU and its NUMA node. Unpinned threads can move |
| `allowed_cpus` | Progress thread's Linux CPU list |
| `sibling_cpus` | CPUs sharing the sampled physical core, including the sampled CPU |
| `ring_numa_node` | NUMA nodes of the first, middle and last existing host-ring pages. `-1` means unknown, including CUDA rings. `-2` means mixed |
| `network_devices` | Observed endpoint network devices and their sysfs NUMA nodes. `-1` means unknown locality |

Ring sampling does not fault pages in, and a single sampled node does not establish
placement of the whole ring. Observed network devices do not establish which rails
carry payload traffic. Local sessions can report no NIC.
The read-only Tango attribute `UcxTopology` returns the publisher's snapshot. It and
`UcxSessions` are diagnostics, outside the wire contract: their keys may change in any release.

```python
import json

topology = json.loads(proxy.read_attribute("UcxTopology").value)
```

Set `TANGO_UCX_IDLE` before creating publishers and subscriptions to choose progress
loop behavior for the process.

| Setting | Behavior |
|---|---|
| Unset | Poll for 200 microseconds after the last work, then wait for UCX or application events |
| `wait` | Wait as soon as a pass finds no work. CPU use is lower, at a possible cost in wake-up latency and throughput |
| `spin` | Poll continuously |

Compare modes at the application's frame rate and latency requirement using the
[CPU measurements](docs/benchmarks.md) and
[benchmark tools](https://github.com/srwohl/tango-ucx-benchmarks).

## Development and reference

```sh
pixi run test
pixi run test-python
pixi run check
pixi run -e gpu test-gpu
```

`test` includes the focused Python suite. `check` checks public names against the
lists in `tools/`, the glossary, the wire registry and target layering. `pixi run test-tsan`
and `pixi run test-asan` run the sanitizer builds. Use `pixi run build-profile`
for an optimized build with symbols and frame pointers.

### Documentation

| Document | Read it to |
|---|---|
| [How tango-ucx works](docs/guide.md) | learn the code, chapter by chapter, with the places that are easy to get wrong |
| [Glossary](CONTEXT.md) | look up the exact meaning of a term |
| [Diagrams](docs/diagrams.md) | see the structure, the messages and every state machine |
| [Roadmap](docs/roadmap.md) | see what comes next, and what is still open |
| [Benchmarks](docs/benchmarks.md) | see the measurement method and results from 2026-10 |
| [Tomography pipeline notes](docs/tomography-pipeline.md) | see planning notes for one large application |

The license is LGPL-3.0-or-later. See [LICENSE](LICENSE).
