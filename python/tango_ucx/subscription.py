# SPDX-FileCopyrightText: 2026 Copyright contributors to the tango-ucx project
# SPDX-License-Identifier: LGPL-3.0-or-later

import enum
import importlib
import math
import re

from . import Failed
from ._async import AsyncSubscription


_BUDGET = re.compile(r"^\s*([0-9]+)\s*(B|KiB|MiB|GiB)\s*$", re.IGNORECASE)
_MEMORY = re.compile(r"^(cuda|pinned):(0|[1-9][0-9]*)$")
_UNITS = {"b": 1, "kib": 1024, "mib": 1024**2, "gib": 1024**3}


def _budget_bytes(value):
    if isinstance(value, int) and not isinstance(value, bool):
        if value <= 0:
            raise ValueError("budget must be positive")
        return value
    if isinstance(value, str):
        match = _BUDGET.fullmatch(value)
        if match:
            result = int(match.group(1)) * _UNITS[match.group(2).lower()]
            if result > 0:
                return result
    raise ValueError("budget must be a positive byte count or a size such as '256MiB'")


def _seconds(value, name):
    if isinstance(value, bool):
        raise ValueError(f"{name} must be a non-negative number")
    try:
        seconds = float(value)
    except (OverflowError, TypeError, ValueError) as error:
        raise ValueError(f"{name} must be a non-negative number") from error
    if not math.isfinite(seconds) or seconds < 0:
        raise ValueError(f"{name} must be a non-negative number")
    return seconds


def _device_name(device):
    """A device's full name, for the library's own Tango proxy: a name as given, or a
    tango.DeviceProxy's, with its host and port when it has no database."""
    if isinstance(device, str):
        return device
    try:
        name = device.dev_name()
        if not device.is_dbase_used():
            return f"{device.get_dev_host()}:{device.get_dev_port()}/{name}#dbase=no"
        return f"tango://{device.get_db_host()}:{device.get_db_port()}/{name}"
    except AttributeError as error:
        raise TypeError("device must be a device name or a tango.DeviceProxy") from error


class Delivery(enum.Enum):
    """How a subscription takes frames. EVERY takes each frame, and PULL takes the ranges the
    device's set of pullers hands it: both hold the device, which waits for them, and both join
    before the device starts. LATEST takes the newest frame when it has room."""

    EVERY = "every"
    LATEST = "latest"
    PULL = "pull"


def subscribe(
    device,
    *,
    delivery=Delivery.EVERY,
    range=0,
    budget="256MiB",
    batch=1,
    max_wait=0.01,
    max_rate=None,
    memory="host",
    allow_gpu_over_tcp=False,
    label="",
    progress_cpu=-1,
    net_devices="",
    follow=False,
    timeout=5.0,
):
    """Opens a session of `delivery` on the device, a name or a tango.DeviceProxy. A puller takes
    `range` frames at each of its turns: at least 1 for PULL, and 0 for the others. `max_rate` is
    LATEST's only. With `follow` the subscription goes on from series to series of the device:
    Subscription.next moves to the next. `timeout` bounds the wait for the Open, and with `follow`
    for a series the subscription can join."""
    if not isinstance(delivery, Delivery):
        raise ValueError("delivery must be a tango_ucx.Delivery")
    if isinstance(range, bool) or not isinstance(range, int) or range < 0:
        raise ValueError("range must be a non-negative integer")
    budget = _budget_bytes(budget)
    if isinstance(batch, bool) or not isinstance(batch, int) or batch < 1:
        raise ValueError("batch must be a positive integer")
    max_wait = _seconds(max_wait, "max_wait")
    max_rate = 0.0 if max_rate is None else _seconds(max_rate, "max_rate")
    native_options = {"range": range}
    if memory != "host":
        match = _MEMORY.fullmatch(memory) if isinstance(memory, str) else None
        if not match:
            raise ValueError("memory must be 'host', 'cuda:N' or 'pinned:N', N being the GPU's number")
        native_options["gpu" if match.group(1) == "cuda" else "pinned"] = int(match.group(2))
    if not isinstance(label, str):
        raise ValueError("label must be a string")
    if (
        isinstance(progress_cpu, bool)
        or not isinstance(progress_cpu, int)
        or not -1 <= progress_cpu <= 2147483647
    ):
        raise ValueError("progress_cpu must be -1 or a non-negative CPU number in the supported range")
    if progress_cpu != -1:
        native_options["progress_cpu"] = progress_cpu
    if not isinstance(net_devices, str) or "\0" in net_devices:
        raise ValueError("net_devices must be a string without NUL")
    if net_devices:
        native_options["net_devices"] = net_devices
    if not isinstance(follow, bool):
        raise ValueError("follow must be a bool")
    timeout = _seconds(timeout, "timeout")

    _core = importlib.import_module("tango_ucx._core")
    native = _core.subscribe(
        _device_name(device),
        delivery.value,
        budget,
        batch,
        max_wait,
        max_rate,
        allow_gpu_over_tcp,
        label,
        follow,
        timeout,
        **native_options,
    )
    return Subscription(native)


class Batch:
    def __init__(self, native):
        self._native = native
        self._records = None

    @property
    def array(self):
        array = self._native.array
        array.setflags(write=False)
        return array

    def payload(self, frame):
        return self._native.payload(frame)

    def part(self, name, frame):
        """A retained part as frame `frame` names it, as a read-only array."""
        return self._native.part(name, frame)

    def part_revision(self, name, frame):
        return self._native.part_revision(name, frame)

    @property
    def records(self):
        """Read-only host records view, backed by cached storage for this batch."""
        if self._records is None:
            records = self._native.records
            records.setflags(write=False)
            self._records = records
        return self._records.view(dtype=self._records.dtype.newbyteorder("|"))

    @property
    def frames(self):
        return self._native.frames

    @property
    def gpu(self):
        return self._native.gpu

    def copy(self):
        return Batch(self._native.copy())

    def gpu_view(self, stream=None):
        return GpuView(self._native.gpu_view(stream))

    def release_after(self, stream=None):
        """Pinned host receive: record completion after queueing the last upload read."""
        self._native.release_after(stream)


class GpuView:
    def __init__(self, native):
        self._native = native

    def __dlpack__(self, stream=None, max_version=None, dl_device=None, copy=None):
        return self._native.dlpack(stream, max_version, dl_device, copy)

    def __dlpack_device__(self):
        return self._native.device

    def payload(self, frame):
        """One frame's bytes, with DLPack and a pointer for external CUDA adapters."""
        return _GpuPayload(self._native, frame)

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, traceback):
        self._native.close()


class _GpuPayload:
    def __init__(self, native, frame):
        self._native = native
        self._frame = frame
        native.payload_bytes(frame)  # validate while the view is open

    @property
    def ptr(self):
        return self._native.pointer(self._frame)

    @property
    def nbytes(self):
        return self._native.payload_bytes(self._frame)

    def __dlpack__(self, stream=None, max_version=None, dl_device=None, copy=None):
        return self._native.dlpack(stream, max_version, dl_device, copy, self._frame)

    def __dlpack_device__(self):
        return self._native.device


class Subscription(AsyncSubscription):
    def __init__(self, native):
        self._native = native

    @property
    def fd(self):
        return self._native.fd

    @property
    def outcome(self):
        return self._native.outcome

    @property
    def description(self):
        return self._native.description

    @property
    def instance_number(self):
        """Counts the device's series from 1; 0 when the publisher did not say."""
        return self._native.instance_number

    def health(self):
        return self._native.health()

    def part(self, name):
        """A retained part's newest revision, as a read-only array, once the series ended after
        End: results the device wrote after the last frame. Before, read Batch.part."""
        return self._native.part(name)

    def part_revision(self, name):
        return self._native.part_revision(name)

    def read(self, timeout=None):
        batch = self._native.read(timeout=timeout)
        return None if batch is None else Batch(batch)

    def next(self, timeout=None):
        """Following: moves to the next series, closing this one; batches already read stay
        valid. An every subscription joined it ahead; pull and latest join it here. A series not
        joined shows as instance_number jumping by more than one. False when no series came within
        `timeout` seconds, and always without follow. Iterating a subscription reads one series."""
        return self._native.next(timeout)

    def leave(self, timeout=5.0):
        """A puller leaves the set: it takes no new range, receives the rest of the range it is
        in, and then ends cancelled. For every and latest it is close. Raises when the publisher
        cannot be told."""
        self._native.leave(timeout)

    def close(self, timeout=5.0):
        self._native.close(timeout)

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, traceback):
        self.close()

    def __iter__(self):
        return self

    def __next__(self):
        batch = self.read()
        if batch is not None:
            return batch
        if self.outcome == "failed":
            health = self.health()
            raise Failed(
                health.get("failure", "subscription failed"),
                last_index=health.get("last_index", 0),
            )
        raise StopIteration
