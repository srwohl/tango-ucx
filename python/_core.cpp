// SPDX-FileCopyrightText: 2026 Copyright contributors to the tango-ucx project
// SPDX-License-Identifier: LGPL-3.0-or-later

#include "transport.h"

#include <tango-ucx/tango.h>
#include <tango-ucx/ucx.h>

#include <tango/tango.h>

#include <dlpack/dlpack.h>
#include <pybind11/numpy.h>
#include <pybind11/pybind11.h>
#include <pybind11/stl.h>

#include <algorithm>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <limits>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

namespace py = pybind11;
using namespace TangoUcx;

namespace
{
using Clock = std::chrono::steady_clock;

std::string require_string(py::handle value, const char *name)
{
    if(!py::isinstance<py::str>(value))
        throw std::invalid_argument(std::string(name) + " must be a string");
    return py::cast<std::string>(value);
}

std::uint64_t require_unsigned(py::handle value, const char *name)
{
    if(!PyLong_Check(value.ptr()) || PyBool_Check(value.ptr()))
        throw std::invalid_argument(std::string(name) + " must be a non-negative integer");
    auto result = PyLong_AsUnsignedLongLong(value.ptr());
    if(PyErr_Occurred())
    {
        PyErr_Clear();
        throw std::invalid_argument(std::string(name) + " must be a non-negative integer");
    }
    return static_cast<std::uint64_t>(result);
}

bool require_bool(py::handle value, const char *name)
{
    if(!PyBool_Check(value.ptr()))
        throw std::invalid_argument(std::string(name) + " must be a bool");
    return value.ptr() == Py_True;
}

double require_seconds(py::handle value, const char *name)
{
    if(PyBool_Check(value.ptr()) || !PyNumber_Check(value.ptr()))
        throw std::invalid_argument(std::string(name) + " must be a non-negative number");
    const double seconds = PyFloat_AsDouble(value.ptr());
    if(PyErr_Occurred())
    {
        PyErr_Clear();
        throw std::invalid_argument(std::string(name) + " must be a non-negative number");
    }
    if(!std::isfinite(seconds) || seconds < 0)
        throw std::invalid_argument(std::string(name) + " must be a finite non-negative number");
    return seconds;
}

Clock::time_point deadline_after(double seconds)
{
    if(!std::isfinite(seconds) || seconds < 0)
        throw std::invalid_argument("timeout must be a finite non-negative number");
    const auto now = Clock::now();
    const auto room = Clock::time_point::max() - now;
    const auto requested = std::chrono::duration<double>(seconds);
    if(requested >= room)
        return Clock::time_point::max();
    return now + std::chrono::duration_cast<Clock::duration>(requested);
}

Clock::time_point read_deadline(py::handle timeout)
{
    if(timeout.is_none())
        return Clock::time_point::max();
    return deadline_after(require_seconds(timeout, "timeout"));
}

std::string element_name(Element element)
{
    switch(element)
    {
        case Element::U8:
            return "u8";
        case Element::U16:
            return "u16";
        case Element::U32:
            return "u32";
        case Element::U64:
            return "u64";
        case Element::I8:
            return "i8";
        case Element::I16:
            return "i16";
        case Element::I32:
            return "i32";
        case Element::I64:
            return "i64";
        case Element::F32:
            return "f32";
        case Element::F64:
            return "f64";
        case Element::Bytes:
            return "bytes";
    }
    throw std::invalid_argument("unknown element type");
}

py::dict description_dict(const Description &description)
{
    py::dict result;
    result["element"] = element_name(description.element);
    py::tuple shape(description.shape.size());
    for(std::size_t i = 0; i < description.shape.size(); ++i)
        shape[i] = py::int_(description.shape[i]);
    result["shape"] = std::move(shape);
    result["field_bytes"] = description.field_bytes;
    result["field_dtype"] = description.field_dtype;
    result["max_payload_bytes"] = description.max_payload_bytes; // nonzero: an opaque stream
    result["application_text"] = description.application_text;
    py::list parts;
    for(const auto &part : description.parts)
    {
        py::dict entry;
        entry["name"] = part.name;
        entry["element"] = element_name(part.element);
        py::tuple part_shape(part.shape.size());
        for(std::size_t i = 0; i < part.shape.size(); ++i)
            part_shape[i] = py::int_(part.shape[i]);
        entry["shape"] = std::move(part_shape);
        entry["max_bytes"] = part.max_bytes; // nonzero: bytes up to this many
        parts.append(std::move(entry));
    }
    result["parts"] = std::move(parts);
    return result;
}

py::dict health_dict(const Health &health)
{
    py::dict result;
    result["frames"] = health.frames;
    result["skipped"] = health.skipped;
    result["every"] = health.every;
    result["latest"] = health.latest;
    result["failed_every"] = health.failed_every;
    result["pressure"] = health.pressure;
    result["pressure_from"] = health.pressure_from;
    result["slots_free"] = health.slots_free;
    result["slots_held"] = health.slots_held;
    result["last_index"] = health.last_index;
    result["transfer_max_ns"] = health.transfer_max_ns;
    result["transfer_mean_ns"] = health.transfer_mean_ns;
    result["quarantined_bytes"] = health.quarantined_bytes;
    result["memory_hooks"] = health.memory_hooks;
    result["started"] = health.started;
    result["transport"] = health.transport;
    result["failure"] = health.failure;
    py::dict topology;
    topology["cpu"] = health.topology.cpu;
    topology["numa_node"] = health.topology.numa_node;
    topology["ring_numa_node"] = health.topology.ring_numa_node;
    topology["allowed_cpus"] = health.topology.allowed_cpus;
    topology["sibling_cpus"] = health.topology.sibling_cpus;
    py::list devices;
    for(const auto &device : health.topology.network_devices)
    {
        py::dict entry;
        entry["name"] = device.name;
        entry["numa_node"] = device.numa_node;
        devices.append(std::move(entry));
    }
    topology["network_devices"] = std::move(devices);
    result["topology"] = std::move(topology);
    return result;
}

py::object outcome_name(std::optional<Outcome> outcome)
{
    if(!outcome)
        return py::none();
    switch(*outcome)
    {
        case Outcome::End:
            return py::str("end");
        case Outcome::Failed:
            return py::str("failed");
        case Outcome::Cancelled:
            return py::str("cancelled");
    }
    return py::none();
}

py::dtype payload_dtype(Element element)
{
    switch(element)
    {
        case Element::U8:
        case Element::Bytes:
            return py::dtype::of<std::uint8_t>();
        case Element::U16:
            return py::dtype::of<std::uint16_t>();
        case Element::U32:
            return py::dtype::of<std::uint32_t>();
        case Element::U64:
            return py::dtype::of<std::uint64_t>();
        case Element::I8:
            return py::dtype::of<std::int8_t>();
        case Element::I16:
            return py::dtype::of<std::int16_t>();
        case Element::I32:
            return py::dtype::of<std::int32_t>();
        case Element::I64:
            return py::dtype::of<std::int64_t>();
        case Element::F32:
            return py::dtype::of<float>();
        case Element::F64:
            return py::dtype::of<double>();
    }
    throw std::invalid_argument("unknown element type");
}

py::object numpy_field_dtype(const py::module_ &numpy, const std::string &spelling)
{
    try
    {
        auto ast = py::module_::import("ast");
        return numpy.attr("dtype")(ast.attr("literal_eval")(spelling));
    }
    catch(const py::error_already_set &)
    {
        PyErr_Clear();
    }
    return numpy.attr("dtype")(spelling);
}

void validate_dtype_alignment(py::handle dtype, std::uintptr_t record_address, std::uint64_t offset,
                              std::uint64_t record_stride,
                              std::vector<std::uint64_t> &array_strides)
{
    const auto alignment = dtype.attr("alignment").cast<std::uint64_t>();
    if(alignment && ((record_address + offset) % alignment || record_stride % alignment ||
                     std::any_of(array_strides.begin(), array_strides.end(),
                                 [alignment](auto stride) { return stride % alignment != 0; })))
        throw std::invalid_argument(
            "field_dtype alignment is incompatible with the 8-byte padded record layout");

    py::object subdtype = dtype.attr("subdtype");
    if(!subdtype.is_none())
    {
        py::tuple subarray = subdtype.cast<py::tuple>();
        py::handle base = subarray[0];
        array_strides.push_back(base.attr("itemsize").cast<std::uint64_t>());
        validate_dtype_alignment(base, record_address, offset, record_stride, array_strides);
        array_strides.pop_back();
        return;
    }

    py::object names = dtype.attr("names");
    if(names.is_none())
        return;
    py::dict fields = dtype.attr("fields");
    for(py::handle name : names)
    {
        py::tuple field = fields[name].cast<py::tuple>();
        validate_dtype_alignment(field[0], record_address, offset + field[1].cast<std::uint64_t>(),
                                 record_stride, array_strides);
    }
}

py::dtype records_dtype(const Description &description, const void *record_data)
{
    auto numpy = py::module_::import("numpy");
    const std::uint64_t padded_fields = (std::uint64_t(description.field_bytes) + 7) & ~7ull;
    const std::uint64_t record_stride = 16 + padded_fields;
    const auto record_address = reinterpret_cast<std::uintptr_t>(record_data);
    if(record_address % 8 || record_stride % 8)
        throw std::runtime_error("record storage is not 8-byte aligned");

    py::list names;
    py::list formats;
    py::list offsets;
    names.append("index");
    names.append("timestamp");
    formats.append(numpy.attr("dtype")("<u8"));
    formats.append(numpy.attr("dtype")("<u8"));
    offsets.append(0);
    offsets.append(8);

    const std::uint32_t app_offset = 16;
    if(description.field_bytes)
    {
        py::object app_dtype = description.field_dtype.empty()
                                   ? numpy.attr("dtype")("u1")
                                   : numpy_field_dtype(numpy, description.field_dtype);
        if(app_dtype.attr("hasobject").cast<bool>())
            throw std::invalid_argument("field_dtype cannot contain Python object fields");
        auto field_names = app_dtype.attr("names");
        if(field_names.is_none())
        {
            py::object field_format = app_dtype;
            const auto itemsize = app_dtype.attr("itemsize").cast<std::uint64_t>();
            if(!itemsize || description.field_bytes % itemsize)
                throw std::invalid_argument(
                    "field_dtype itemsize must divide field_bytes for scalar application fields");
            const auto count = description.field_bytes / itemsize;
            if(count > 1)
                field_format = numpy.attr("dtype")(py::make_tuple(app_dtype, count));
            std::vector<std::uint64_t> array_strides;
            validate_dtype_alignment(field_format, record_address, app_offset, record_stride,
                                     array_strides);
            names.append("fields");
            formats.append(field_format);
            offsets.append(app_offset);
        }
        else
        {
            std::vector<std::uint64_t> array_strides;
            validate_dtype_alignment(app_dtype, record_address, app_offset, record_stride,
                                     array_strides);
            py::dict app_fields = app_dtype.attr("fields");
            for(py::handle field_name : field_names)
            {
                const std::string name = py::cast<std::string>(field_name);
                if(name == "index" || name == "timestamp")
                    throw std::invalid_argument(
                        "application field names cannot be 'index' or 'timestamp'");
                py::tuple field = app_fields[field_name].cast<py::tuple>();
                const auto offset = field[1].cast<std::uint64_t>();
                if(offset > description.field_bytes ||
                   field[0].attr("itemsize").cast<std::uint64_t>() >
                       description.field_bytes - offset)
                    throw std::invalid_argument("field_dtype extends beyond field_bytes");
                names.append(field_name);
                formats.append(field[0]);
                offsets.append(app_offset + offset);
            }
        }
    }

    py::dict spec;
    spec["names"] = names;
    spec["formats"] = formats;
    spec["offsets"] = offsets;
    spec["itemsize"] = app_offset + padded_fields;
    return numpy.attr("dtype")(spec).cast<py::dtype>();
}

py::ssize_t checked_ssize(std::uint64_t value)
{
    if(value > static_cast<std::uint64_t>(std::numeric_limits<py::ssize_t>::max()))
        throw std::overflow_error("array dimensions exceed NumPy's index range");
    return static_cast<py::ssize_t>(value);
}

const PartDescription &declared_part(const Description &description, const std::string &name)
{
    auto declared = std::ranges::find(description.parts, name, &PartDescription::name);
    if(declared == description.parts.end())
        throw py::key_error("the description declares no part '" + name + "'");
    return *declared;
}
// A retained part as a read-only array: an array part in its element and shape, a part of bytes
// as uint8. With a base the array shares the bytes, which the base keeps; without one it copies.
py::array part_array(const PartDescription &declared, std::span<const std::byte> bytes,
                     py::handle base)
{
    auto dtype =
        declared.max_bytes ? py::dtype::of<std::uint8_t>() : payload_dtype(declared.element);
    std::vector<py::ssize_t> shape;
    if(declared.max_bytes)
        shape.push_back(checked_ssize(bytes.size()));
    for(auto extent : declared.shape)
        shape.push_back(checked_ssize(extent));
    auto *data = const_cast<std::byte *>(bytes.data());
    py::array result = base ? py::array(dtype, shape, data, base) : py::array(dtype, shape, data);
    result.attr("setflags")(py::arg("write") = false);
    return result;
}

class PythonBatch
{
  public:
    PythonBatch(Batch batch, Description description, int gpu = -1)
        : batch_(std::move(batch)), description_(std::move(description)), gpu_(gpu)
    {
    }

    std::size_t frames() const
    {
        return batch_.frames();
    }

    std::uint64_t index(std::size_t frame) const
    {
        return batch_.index(frame);
    }

    bool gpu() const
    {
        return batch_.gpu();
    }

    py::array array(const std::shared_ptr<PythonBatch> &self) const
    {
        if(batch_.gpu()) // its payload is GPU memory: NumPy would read a device pointer
            throw py::value_error("a GPU batch has no host payload array");
        if(description_.max_payload_bytes)
            throw py::value_error("an opaque batch has no array: read each frame");
        const auto dtype = payload_dtype(description_.element);
        std::vector<py::ssize_t> shape;
        shape.reserve(description_.shape.size() + 1);
        shape.push_back(checked_ssize(batch_.frames()));
        for(auto extent : description_.shape)
            shape.push_back(checked_ssize(extent));

        std::vector<py::ssize_t> strides(shape.size());
        py::ssize_t stride = dtype.itemsize();
        for(std::size_t i = shape.size(); i > 0; --i)
        {
            strides[i - 1] = stride;
            if(shape[i - 1] && stride > std::numeric_limits<py::ssize_t>::max() / shape[i - 1])
                throw std::overflow_error("array strides exceed NumPy's index range");
            stride *= shape[i - 1];
        }

        py::array result(dtype, shape, strides, const_cast<void *>(batch_.payload()),
                         py::cast(self));
        result.attr("setflags")(py::arg("write") = false);
        return result;
    }

    // One frame's payload, as it is in the receive ring.
    py::array payload(const std::shared_ptr<PythonBatch> &self, std::size_t frame) const
    {
        if(batch_.gpu())
            throw py::value_error("a GPU batch's frames are in GPU memory");
        if(frame >= batch_.frames())
            throw py::index_error("batch frame");
        const auto bytes = batch_.payload(frame);
        py::array result(py::dtype::of<std::uint8_t>(), {checked_ssize(bytes.size())}, {1},
                         const_cast<std::byte *>(bytes.data()), py::cast(self));
        result.attr("setflags")(py::arg("write") = false);
        return result;
    }

    // A retained part as the frame names it: an array part in its element and shape, a part of
    // bytes as uint8. The batch keeps its bytes.
    py::array part(const std::shared_ptr<PythonBatch> &self, const std::string &name,
                   std::size_t frame) const
    {
        if(frame >= batch_.frames())
            throw py::index_error("batch frame");
        const auto &declared = declared_part(description_, name);
        return part_array(declared, batch_.part(name, frame), py::cast(self));
    }
    std::uint64_t part_revision(const std::string &name, std::size_t frame) const
    {
        if(frame >= batch_.frames())
            throw py::index_error("batch frame");
        declared_part(description_, name);
        return batch_.part_revision(name, frame);
    }

    py::array records(const std::shared_ptr<PythonBatch> &self) const
    {
        py::array result(records_dtype(description_, batch_.records()),
                         {checked_ssize(batch_.frames())},
                         {checked_ssize(16 + ((description_.field_bytes + 7ull) & ~7ull))},
                         const_cast<void *>(batch_.records()), py::cast(self));
        result.attr("setflags")(py::arg("write") = false);
        return result;
    }

    std::shared_ptr<PythonBatch> copy() const
    {
        return std::make_shared<PythonBatch>(batch_.copy(), description_);
    }
    void release_after(py::handle stream);

  private:
    friend class PythonGpuView;
    Batch batch_;
    Description description_;
    int gpu_ = -1;
    bool viewed_ = false;
};

// DLPack's stream: None and -1 name none, 1 is CUDA's default stream, 2 its per-thread default,
// anything larger a stream's pointer.
std::optional<GpuStream> gpu_stream(py::handle stream)
{
    if(stream.is_none())
        return std::nullopt;
    const auto value = stream.cast<std::intptr_t>();
    if(value == -1)
        return std::nullopt;
    if(value <= 0)
        throw py::buffer_error("stream must be None, -1, 1, 2 or a CUDA stream's pointer");
    return GpuStream{value == 1 ? nullptr : reinterpret_cast<void *>(value)};
}
void PythonBatch::release_after(py::handle stream)
{
    batch_.release_after(gpu_stream(stream).value_or(GpuStream{}));
}

// One DLPack export. The managed-tensor deleter destroys it: the hold ends before the batch.
struct Export
{
    DLManagedTensorVersioned managed{};
    std::vector<std::int64_t> shape, strides;
    std::shared_ptr<PythonBatch> batch;
    std::shared_ptr<void> hold;
};

// The GPU view of one batch. The first export begins the batch's hold on the view's GPU stream;
// the view's scope and every export keep it, and the last of them to end records the event.
class PythonGpuView
{
  public:
    PythonGpuView(std::shared_ptr<PythonBatch> batch, py::handle stream)
        : batch_(std::move(batch)), stream_(gpu_stream(stream))
    {
        if(!batch_->gpu() || std::exchange(batch_->viewed_, true))
            throw std::logic_error("gpu_view needs a GPU batch; a batch has one GPU view");
    }

    py::tuple device() const
    {
        return py::make_tuple(int(kDLCUDA), require_open().gpu_);
    }

    py::capsule dlpack(py::handle stream, py::handle max_version, py::handle dl_device,
                       py::handle copy, std::optional<std::size_t> frame)
    {
        const PythonBatch &batch = require_open();
        if(frame)
            (void)batch.batch_.payload_bytes(*frame);
        else if(batch.description_.max_payload_bytes)
            throw py::buffer_error("an opaque GPU batch exports each frame with payload(i)");
        // The unversioned capsule cannot say read-only, and the receive ring is.
        if(max_version.is_none() || max_version.cast<std::pair<int, int>>().first < 1)
            throw py::buffer_error("a GPU view exports DLPack 1.0: pass max_version=(1, 0)");
        if(!dl_device.is_none() && !dl_device.equal(device()))
            throw py::buffer_error("a GPU view exports on the GPU of its batch only");
        if(copy.ptr() == Py_True)
            throw py::buffer_error("a GPU view does not copy");
        const auto named = gpu_stream(stream);
        if(named && stream_ && named->handle != stream_->handle)
            throw py::buffer_error("every export of a GPU view uses the view's GPU stream");
        if(!stream_)
            stream_ = named.value_or(GpuStream{});
        if(!hold_)
            hold_ = transport::begin_gpu_view(batch.batch_, *stream_);

        auto e = std::make_unique<Export>();
        e->batch = batch_;
        e->hold = hold_;
        if(frame)
            e->shape.push_back(checked_ssize(batch.batch_.payload_bytes(*frame)));
        else
        {
            e->shape.push_back(checked_ssize(batch.frames()));
            for(auto extent : batch.description_.shape)
                e->shape.push_back(checked_ssize(extent));
        }
        e->strides.assign(e->shape.size(), 1); // in elements
        for(std::size_t i = e->shape.size() - 1; i > 0; --i)
            e->strides[i - 1] = e->strides[i] * e->shape[i];
        const auto dtype = payload_dtype(frame ? Element::U8 : batch.description_.element);
        const auto code = dtype.kind() == 'u' ? kDLUInt : dtype.kind() == 'i' ? kDLInt : kDLFloat;
        e->managed.version = {1, 0};
        e->managed.manager_ctx = e.get();
        e->managed.deleter = [](DLManagedTensorVersioned *m)
        { delete static_cast<Export *>(m->manager_ctx); };
        e->managed.flags = DLPACK_FLAG_BITMASK_READ_ONLY;
        e->managed.dl_tensor = {
            const_cast<void *>(frame ? transport::gpu_payload(batch.batch_, *frame)
                                     : batch.batch_.payload()),
            {kDLCUDA, batch.gpu_},
            std::int32_t(e->shape.size()),
            {std::uint8_t(code), std::uint8_t(dtype.itemsize() * 8), 1},
            e->shape.data(),
            e->strides.data(),
            0};
        // A consumer renames the capsule and owns the deleter; an abandoned capsule calls it here.
        py::capsule capsule(&e->managed, "dltensor_versioned",
                            [](PyObject *abandoned)
                            {
                                if(PyCapsule_IsValid(abandoned, "dltensor_versioned"))
                                {
                                    auto *m = static_cast<DLManagedTensorVersioned *>(
                                        PyCapsule_GetPointer(abandoned, "dltensor_versioned"));
                                    m->deleter(m);
                                }
                            });
        (void)e.release();
        return capsule;
    }

    std::uintptr_t pointer(std::size_t frame)
    {
        const auto &batch = require_open();
        const void *ptr = transport::gpu_payload(batch.batch_, frame);
        if(!stream_)
            stream_ = GpuStream{};
        if(!hold_)
            hold_ = transport::begin_gpu_view(batch.batch_, *stream_);
        return reinterpret_cast<std::uintptr_t>(ptr);
    }
    std::size_t payload_bytes(std::size_t frame) const
    {
        return require_open().batch_.payload_bytes(frame);
    }

    void close()
    {
        hold_.reset();
        batch_.reset();
    }

  private:
    const PythonBatch &require_open() const
    {
        if(!batch_)
            throw py::buffer_error("the GPU view has ended");
        return *batch_;
    }

    std::shared_ptr<PythonBatch> batch_;
    std::shared_ptr<void> hold_; // ends before batch_
    std::optional<GpuStream> stream_;
};

class PythonSubscription
{
  public:
    PythonSubscription(Subscription subscription, int gpu)
        : subscription_(std::move(subscription)), gpu_(gpu)
    {
    }

    ~PythonSubscription()
    {
        try
        {
            close(2.0);
        }
        catch(...)
        {
        }
    }

    py::object read(py::handle timeout)
    {
        const auto deadline = read_deadline(timeout);
        std::optional<Batch> batch;
        {
            py::gil_scoped_release release;
            batch = subscription_.read(deadline);
        }
        if(!batch)
            return py::none();
        return py::cast(
            std::make_shared<PythonBatch>(std::move(*batch), subscription_.description(), gpu_));
    }

    int fd() const
    {
        return subscription_.fd();
    }

    py::object outcome() const
    {
        return outcome_name(subscription_.outcome());
    }

    py::dict description() const
    {
        return description_dict(subscription_.description());
    }

    std::uint64_t instance_number() const
    {
        return subscription_.instance_number();
    }

    py::dict health() const
    {
        return health_dict(subscription_.health());
    }

    void close(double timeout)
    {
        const auto deadline = deadline_after(timeout);
        py::gil_scoped_release release;
        subscription_.close(deadline);
    }

    void leave(double timeout)
    {
        const auto deadline = deadline_after(timeout);
        py::gil_scoped_release release;
        subscription_.leave(deadline);
    }

    // The newest revision of a part once the series ended after End, copied: next frees it.
    py::array part(const std::string &name) const
    {
        const auto &declared = declared_part(subscription_.description(), name);
        return part_array(declared, subscription_.part(name), py::handle());
    }
    std::uint64_t part_revision(const std::string &name) const
    {
        declared_part(subscription_.description(), name);
        return subscription_.part_revision(name);
    }

    bool next(py::handle timeout)
    {
        const auto deadline = read_deadline(timeout);
        py::gil_scoped_release release;
        return subscription_.next(deadline);
    }

  private:
    Subscription subscription_;
    int gpu_;
};

// Tango's errors are CORBA exceptions, which Python would see only as an unknown error.
[[noreturn]] void raise_tango(const Tango::DevFailed &failed)
{
    std::string why = "Tango failed";
    if(failed.errors.length() > 0)
        why = std::string(failed.errors[0].reason.in()) + ": " + failed.errors[0].desc.in();
    throw std::runtime_error(why);
}

// Discovery, Open and Close, and following, are the C++ library's: Python writes no document.
std::shared_ptr<PythonSubscription>
python_subscribe(const std::string &device, py::handle delivery, py::handle budget,
                 py::handle batch, py::handle max_wait_seconds, py::handle max_rate,
                 py::handle allow_gpu_over_tcp, py::handle label, bool follow, double timeout,
                 int gpu, std::uint32_t range, int pinned, int progress_cpu, py::handle net_devices)
{
    const auto delivery_name = require_string(delivery, "delivery");
    SubscriptionOptions options;
    if(delivery_name == "every")
        options.delivery = Delivery::Every;
    else if(delivery_name == "latest")
        options.delivery = Delivery::Latest;
    else if(delivery_name == "pull")
        options.delivery = Delivery::Pull;
    else
        throw std::invalid_argument("delivery is every, latest or pull");
    options.range = range;
    options.budget = require_unsigned(budget, "budget");
    const auto batch_size = require_unsigned(batch, "batch");
    if(batch_size > std::numeric_limits<std::uint32_t>::max())
        throw std::invalid_argument("batch is outside the supported range");
    options.batch = static_cast<std::uint32_t>(batch_size);

    const double max_wait = require_seconds(max_wait_seconds, "max_wait_seconds");
    const std::chrono::duration<double, std::micro> max_wait_us =
        std::chrono::duration<double>(max_wait);
    if(max_wait_us.count() > std::numeric_limits<std::int64_t>::max())
        throw std::invalid_argument("max_wait_seconds is outside the supported range");
    options.max_wait = std::chrono::microseconds(static_cast<std::int64_t>(max_wait_us.count()));

    if(max_rate.is_none())
        options.max_rate = 0;
    else
        options.max_rate = require_seconds(max_rate, "max_rate");
    options.allow_gpu_over_tcp = require_bool(allow_gpu_over_tcp, "allow_gpu_over_tcp");
    options.label = require_string(label, "label");
    options.gpu = gpu;
    options.pinned = pinned;
    options.progress_cpu = progress_cpu;
    options.net_devices = require_string(net_devices, "net_devices");
    options.follow = follow;

    const auto deadline = deadline_after(timeout);
    std::optional<Subscription> subscription;
    {
        py::gil_scoped_release release;
        try
        {
            Tango::DeviceProxy proxy(device);
            subscription.emplace(TangoUcx::subscribe(proxy, std::move(options), deadline));
        }
        catch(const Tango::DevFailed &failed)
        {
            raise_tango(failed);
        }
    }
    return std::make_shared<PythonSubscription>(std::move(*subscription), gpu);
}

} // namespace

PYBIND11_MODULE(_core, module)
{
    module.doc() = "Native host transport bridge for tango_ucx.";

    py::class_<PythonBatch, std::shared_ptr<PythonBatch>>(module, "Batch")
        .def_property_readonly("array", [](const std::shared_ptr<PythonBatch> &batch)
                               { return batch->array(batch); })
        .def_property_readonly("records", [](const std::shared_ptr<PythonBatch> &batch)
                               { return batch->records(batch); })
        .def_property_readonly("frames", &PythonBatch::frames)
        .def_property_readonly("gpu", &PythonBatch::gpu)
        .def("index", &PythonBatch::index, py::arg("frame"))
        .def(
            "payload", [](const std::shared_ptr<PythonBatch> &batch, std::size_t frame)
            { return batch->payload(batch, frame); }, py::arg("frame"))
        .def(
            "part",
            [](const std::shared_ptr<PythonBatch> &batch, const std::string &name,
               std::size_t frame) { return batch->part(batch, name, frame); },
            py::arg("name"), py::arg("frame"))
        .def("part_revision", &PythonBatch::part_revision, py::arg("name"), py::arg("frame"))
        .def("copy", &PythonBatch::copy)
        .def("release_after", &PythonBatch::release_after, py::arg("stream") = py::none())
        .def(
            "gpu_view", [](const std::shared_ptr<PythonBatch> &batch, py::handle stream)
            { return std::make_shared<PythonGpuView>(batch, stream); },
            py::arg("stream") = py::none());

    py::class_<PythonGpuView, std::shared_ptr<PythonGpuView>>(module, "GpuView")
        .def("dlpack", &PythonGpuView::dlpack, py::arg("stream"), py::arg("max_version"),
             py::arg("dl_device"), py::arg("copy"), py::arg("frame") = py::none())
        .def("pointer", &PythonGpuView::pointer, py::arg("frame"))
        .def("payload_bytes", &PythonGpuView::payload_bytes, py::arg("frame"))
        .def_property_readonly("device", &PythonGpuView::device)
        .def("close", &PythonGpuView::close);

    py::class_<PythonSubscription, std::shared_ptr<PythonSubscription>>(module, "Subscription")
        .def("read", &PythonSubscription::read, py::arg("timeout") = py::none())
        .def_property_readonly("fd", &PythonSubscription::fd)
        .def_property_readonly("outcome", &PythonSubscription::outcome)
        .def_property_readonly("description", &PythonSubscription::description)
        .def_property_readonly("instance_number", &PythonSubscription::instance_number)
        .def("health", &PythonSubscription::health)
        .def("part", &PythonSubscription::part, py::arg("name"))
        .def("part_revision", &PythonSubscription::part_revision, py::arg("name"))
        .def("next", &PythonSubscription::next, py::arg("timeout") = py::none())
        .def("leave", &PythonSubscription::leave, py::arg("timeout") = 5.0)
        .def("close", &PythonSubscription::close, py::arg("timeout") = 5.0);

    module.def("subscribe", &python_subscribe, py::arg("device"), py::arg("delivery"),
               py::arg("budget"), py::arg("batch"), py::arg("max_wait_seconds"),
               py::arg("max_rate"), py::arg("allow_gpu_over_tcp"), py::arg("label"),
               py::arg("follow") = false, py::arg("timeout") = 5.0, py::arg("gpu") = -1,
               py::arg("range") = 0, py::arg("pinned") = -1, py::arg("progress_cpu") = -1,
               py::arg("net_devices") = "");
}
