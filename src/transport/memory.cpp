// SPDX-FileCopyrightText: 2026 Copyright contributors to the tango-ucx project
// SPDX-License-Identifier: LGPL-3.0-or-later
#include "memory.h"
#include "publisher_operations.h"
#include "tables.h"
#include "transport.h"
#include "wire.h"

#include <algorithm>
#include <atomic>
#include <cstring>
#include <format>
#include <limits>
#include <stdexcept>
#include <sys/resource.h>

namespace TangoUcx::transport
{
namespace
{
constexpr std::uint32_t k_max_sessions = 64, k_max_source_slots = 1024, k_max_depth = 65536,
                        k_max_gpu_depth = 4096; // one GPU event per batch row
constexpr std::uint64_t k_max_frame = std::uint64_t{1} << 31, k_region_charge = 64ull << 10;
constexpr std::uint64_t k_pub_fixed =
    8ull * (sizeof(wire::Request) + sizeof(wire::Reply)) + 64ull * 384 + 16ull * 1024;
constexpr std::uint64_t k_sub_fixed = 48ull * 1024;
constexpr std::uint32_t k_latest_copies = 2;
std::atomic<std::uint64_t> pinned{0};
GpuRuntime *registered_gpu = nullptr; // set during static initialization, read after it
std::uint64_t add(std::initializer_list<std::uint64_t> xs)
{
    std::uint64_t r = 0;
    for(auto x : xs)
    {
        if(x > UINT64_MAX - r)
            throw std::invalid_argument("size overflows 64 bits");
        r += x;
    }
    return r;
}
std::uint64_t mul(std::uint64_t a, std::uint64_t b)
{
    if(a && b > UINT64_MAX / a)
        throw std::invalid_argument("size overflows 64 bits");
    return a * b;
}
std::uint64_t align(std::uint64_t n, std::uint64_t a)
{
    return add({n, a - 1}) & ~(a - 1);
}
std::uint64_t element_bytes(Element e)
{
    switch(e)
    {
        case Element::U8:
        case Element::I8:
        case Element::Bytes:
            return 1;
        case Element::U16:
        case Element::I16:
            return 2;
        case Element::U32:
        case Element::I32:
        case Element::F32:
            return 4;
        case Element::U64:
        case Element::I64:
        case Element::F64:
            return 8;
    }
    throw std::invalid_argument("unknown element type");
}
void reserve_pin(std::uint64_t n)
{
    rlimit lim{};
    if(getrlimit(RLIMIT_MEMLOCK, &lim) == 0 && lim.rlim_cur != RLIM_INFINITY && n > lim.rlim_cur)
        throw std::runtime_error(
            std::format("registration needs {} bytes, above RLIMIT_MEMLOCK {}", n, lim.rlim_cur));
    auto old = pinned.fetch_add(n, std::memory_order_acq_rel);
    if(n > UINT64_MAX - old)
    {
        pinned.fetch_sub(n);
        throw std::invalid_argument("process registration total overflows");
    }
    if(getrlimit(RLIMIT_MEMLOCK, &lim) == 0 && lim.rlim_cur != RLIM_INFINITY &&
       old + n > lim.rlim_cur)
    {
        pinned.fetch_sub(n);
        throw std::runtime_error(std::format(
            "process registration total {} exceeds RLIMIT_MEMLOCK {}", old + n, lim.rlim_cur));
    }
}
} // namespace

Sizes sizes_of(const Description &d)
{
    bool opaque = d.max_payload_bytes != 0;
    if(opaque ? !d.shape.empty() : d.shape.empty() || d.shape.size() > 8)
        throw std::invalid_argument(opaque ? "an opaque stream has no shape"
                                           : "a shape needs 1 to 8 extents");
    auto n = opaque ? d.max_payload_bytes : element_bytes(d.element);
    for(auto e : d.shape)
    {
        if(!e)
            throw std::invalid_argument("a zero extent");
        n = mul(n, e);
    }
    if(n > k_max_frame)
        throw std::invalid_argument("a frame over 2 GiB");
    if(d.field_bytes > 1024)
        throw std::invalid_argument("application fields over 1,024 bytes");
    auto padded = std::uint32_t(align(d.field_bytes, 8));
    return {n,
            d.field_bytes,
            padded,
            Record::k_fields + padded,
            std::uint32_t(wire::k_frame_fixed_bytes + padded),
            opaque};
}

std::uint64_t part_bytes(const PartDescription &part)
{
    if(!wire::valid_part_name(part.name))
        throw std::invalid_argument(
            "a part's name is 1 to 64 letters, digits, '_', '-', '.' or '/'");
    if(part.max_bytes ? !part.shape.empty() : part.shape.empty() || part.shape.size() > 8)
        throw std::invalid_argument(std::format("part '{}': an array part has 1 to 8 extents, and "
                                                "a part of bytes a maximum and no shape",
                                                part.name));
    auto n = part.max_bytes ? part.max_bytes : element_bytes(part.element);
    for(auto e : part.shape)
    {
        if(!e)
            throw std::invalid_argument(std::format("part '{}': a zero extent", part.name));
        n = mul(n, e);
    }
    return n;
}
std::uint64_t parts_charge(const Description &d)
{
    if(d.parts.size() > wire::k_max_parts)
        throw std::invalid_argument("a description declares at most 16 parts");
    std::uint64_t charge = 0;
    for(std::size_t i = 0; i < d.parts.size(); ++i)
    {
        for(std::size_t j = 0; j < i; ++j)
            if(d.parts[j].name == d.parts[i].name)
                throw std::invalid_argument(
                    std::format("part '{}' is declared twice", d.parts[i].name));
        charge = add({charge, mul(2, part_bytes(d.parts[i]))});
    }
    return charge;
}

void check_limits(const PublisherLimits &l)
{
    if(l.gpu < -1 || (l.gpu >= 0 && !registered_gpu))
        throw std::invalid_argument("GPU source needs a GPU runtime and a non-negative GPU number");
    if(l.max_sessions < 1 || l.max_sessions > k_max_sessions)
        throw std::invalid_argument("max_sessions must be 1 to 64");
    if(l.lend_source && l.gpu >= 0)
        throw std::invalid_argument("a lent ring is host memory: lend_source needs gpu -1");
}

PublisherPlan plan_publisher(const Description &d, const PublisherLimits &l, std::uint32_t request,
                             std::uint64_t max_header)
{
    PublisherPlan p;
    p.sizes = sizes_of(d);
    check_limits(l);
    if(request > 1024)
        throw std::invalid_argument("UCX request is larger than 1 KiB");
    if(p.sizes.header_bytes > max_header)
        throw std::invalid_argument("frame header does not fit UCX max AM header");
    p.row_count = l.max_sessions;
    p.op_stride = std::uint32_t(align(add({request, sizeof(OpMeta), p.sizes.header_bytes}), 64));
    auto per = add({p.sizes.frame_bytes, p.sizes.record_stride, mul(p.row_count, p.op_stride),
                    sizeof(std::uint64_t) + sizeof(std::uint16_t), l.gpu >= 0 ? 64ull : 0ull});
    auto parts = parts_charge(d);
    auto fixed = add({k_pub_fixed, PublisherOperations::control_bytes(p.row_count, p.op_stride),
                      k_region_charge, parts});
    if(parts && l.budget <= fixed)
        throw std::invalid_argument(std::format(
            "budget {} holds no source ring beside the parts, which take {} bytes held twice",
            l.budget, parts));
    auto room = l.budget > fixed ? l.budget - fixed : 0;
    auto fits = room / per;
    auto slots = std::min<std::uint64_t>(fits, k_max_source_slots);
    if(slots < p.row_count + 2)
        throw std::invalid_argument(
            std::format("budget {} holds {} source slots of {} bytes; {} sessions need {}",
                        l.budget, fits, per, p.row_count, p.row_count + 2));
    if(p.sizes.opaque && !l.lend_source && l.gpu < 0)
    {
        // A log (SourceLog): the budget less the copies for latest sessions and the tables, which
        // are sized for frames of 1/256 of the maximum and take at most an eighth of the budget,
        // as a packed receive ring's are. It holds at least the frames of the maximum that fixed
        // slots would, less the copies, and no more bytes than its entries can fill: a frame of
        // the maximum each, and one skipped at the wrap.
        p.copy_count = k_latest_copies;
        auto copies = mul(p.copy_count, p.sizes.frame_bytes);
        auto table = per - p.sizes.frame_bytes;
        if(room < add({copies, mul(p.row_count + 2ull, per)}))
            throw std::invalid_argument(std::format(
                "budget {} holds no source log of {} frames of {} bytes with {} copies for "
                "latest sessions",
                l.budget, p.row_count + 2, p.sizes.frame_bytes, p.copy_count));
        room -= copies;
        slots = std::max<std::uint64_t>(slots - std::min<std::uint64_t>(slots, p.copy_count),
                                        p.row_count + 2);
        auto most = std::min<std::uint64_t>((room - mul(slots, p.sizes.frame_bytes)) / table,
                                            k_max_source_slots);
        p.slot_count = std::uint32_t(std::clamp<std::uint64_t>(
            std::min(room / add({table, p.sizes.frame_bytes / 256, 1}), room / mul(8, table)),
            slots, most));
        p.log_bytes = std::min(room - mul(p.slot_count, table),
                               mul(p.slot_count + 1ull, p.sizes.frame_bytes));
        p.source_bytes = p.log_bytes + copies;
        p.records_bytes = mul(p.slot_count, p.sizes.record_stride);
        p.ops_bytes = mul(mul(p.slot_count, p.row_count), p.op_stride);
        p.charge = add({fixed, mul(p.slot_count, table), p.source_bytes});
        return p;
    }
    p.slot_count = std::uint32_t(slots);
    p.source_bytes = mul(p.slot_count, p.sizes.frame_bytes);
    p.records_bytes = mul(p.slot_count, p.sizes.record_stride);
    p.ops_bytes = mul(mul(p.slot_count, p.row_count), p.op_stride);
    p.charge = add({fixed, mul(p.slot_count, per)});
    return p;
}

SubscriptionPlan plan_subscription(const Offer &o, const SubscriptionOptions &options,
                                   std::uint32_t request)
{
    SubscriptionPlan p;
    p.sizes = sizes_of(o.description);
    bool holds_device = wire::holds_device(options.delivery);
    if((options.delivery == Delivery::Pull) != (options.range > 0))
        throw std::invalid_argument("a puller takes a range of at least one frame, and no other "
                                    "delivery takes a range");
    if(holds_device && !o.limits.allow_every)
        throw std::invalid_argument("publisher refuses every and pull subscriptions");
    if(request > 1024)
        throw std::invalid_argument("UCX request is larger than 1 KiB");
    if(options.batch < 1)
        throw std::invalid_argument("batch must be at least one");
    if(options.label.size() > 64)
        throw std::invalid_argument("label exceeds 64 bytes");
    if(options.gpu < -1 || options.pinned < -1 || (options.gpu >= 0 && options.pinned >= 0))
        throw std::invalid_argument(
            "choose GPU receive or pinned host receive, with one GPU number");
    if((options.gpu >= 0 || options.pinned >= 0) && !registered_gpu)
        throw std::invalid_argument("GPU receive needs a GPU runtime: link tango-ucx-cuda");
    p.gpu = options.gpu >= 0;
    p.event_gpu = p.gpu ? options.gpu : options.pinned;
    if(!(options.max_rate >= 0) || (holds_device && options.max_rate > 0))
        throw std::invalid_argument("max_rate must be 0 or more, and applies to latest only");
    p.batch_size = options.batch;
    p.max_wait_ns = std::chrono::duration_cast<std::chrono::nanoseconds>(options.max_wait).count();
    p.op_stride = std::uint32_t(align(add({request, 16}), 64));
    auto per = add({p.sizes.frame_bytes, p.sizes.record_stride, p.op_stride, 64, 12, 8});
    auto parts = parts_charge(o.description);
    auto fixed = add({k_sub_fixed, mul(5, p.op_stride), k_region_charge, parts});
    if(parts && options.budget <= fixed)
        throw std::invalid_argument(std::format(
            "budget {} holds no receive ring beside the parts, which take {} bytes held twice",
            options.budget, parts));
    auto fits = options.budget > fixed ? (options.budget - fixed) / per : 0;
    auto cap = p.event_gpu >= 0 ? k_max_gpu_depth : k_max_depth;
    auto depth = std::min<std::uint64_t>(fits, cap);
    if(p.sizes.opaque)
    {
        // A packed ring: the budget less the tables. They are sized for frames of 1/256 of the
        // maximum, and take at most an eighth of the budget.
        per = add({per - p.sizes.frame_bytes, 2 * sizeof(std::uint64_t)});
        auto room = options.budget > fixed ? options.budget - fixed : 0;
        depth = std::min({room / add({per, p.sizes.frame_bytes / 256, 1}), room / mul(8, per),
                          std::uint64_t{cap}});
        depth -= depth % p.batch_size;
        p.payload_bytes = room - depth * per;
        if(depth < 2ull * p.batch_size || p.payload_bytes < mul(3, p.sizes.frame_bytes))
            throw std::invalid_argument(std::format(
                "budget {} holds a ring of {} bytes and {} frames; it needs three frames of {} "
                "bytes and two batches of {}",
                options.budget, p.payload_bytes, depth, p.sizes.frame_bytes, p.batch_size));
    }
    else
    {
        depth -= depth % p.batch_size;
        if(depth < 2ull * p.batch_size)
            throw std::invalid_argument(std::format(
                "budget {} holds {} frames of {} bytes; two batches of {} need {} bytes",
                options.budget, fits, per, p.batch_size,
                add({fixed, mul(2ull * p.batch_size, per)})));
        p.payload_bytes = mul(depth, p.sizes.frame_bytes);
    }
    p.ring_depth = std::uint32_t(depth);
    p.records_bytes = mul(p.ring_depth, p.sizes.record_stride);
    p.recv_ops_bytes = mul(p.ring_depth, p.op_stride);
    p.charge = add({fixed, mul(p.ring_depth, per), p.sizes.opaque ? p.payload_bytes : 0});
    return p;
}

Region::~Region()
{
    unmap();
}
Region::Region(Region &&o) noexcept
    : context_(o.context_), memh_(o.memh_), base_(o.base_), bytes_(o.bytes_),
      reserved_(o.reserved_), owner_(std::move(o.owner_))
{
    o.memh_ = nullptr;
    o.base_ = nullptr;
    o.bytes_ = o.reserved_ = 0;
}
Region &Region::operator=(Region &&o) noexcept
{
    if(this != &o)
    {
        unmap();
        context_ = o.context_;
        memh_ = o.memh_;
        base_ = o.base_;
        bytes_ = o.bytes_;
        reserved_ = o.reserved_;
        owner_ = std::move(o.owner_);
        o.memh_ = nullptr;
        o.base_ = nullptr;
        o.bytes_ = o.reserved_ = 0;
    }
    return *this;
}
Region Region::allocate(ucp_context_h ctx, std::uint64_t bytes)
{
    Region r;
    r.context_ = ctx;
    reserve_pin(bytes);
    r.reserved_ = bytes;
    ucp_mem_map_params_t p{};
    p.field_mask = UCP_MEM_MAP_PARAM_FIELD_LENGTH | UCP_MEM_MAP_PARAM_FIELD_FLAGS;
    p.length = bytes;
    p.flags = UCP_MEM_MAP_ALLOCATE;
    auto st = ucp_mem_map(ctx, &p, &r.memh_);
    if(st != UCS_OK)
    {
        r.unmap();
        throw std::runtime_error(std::string("ucp_mem_map: ") + ucs_status_string(st));
    }
    ucp_mem_attr_t a{};
    a.field_mask = UCP_MEM_ATTR_FIELD_ADDRESS | UCP_MEM_ATTR_FIELD_LENGTH;
    st = ucp_mem_query(r.memh_, &a);
    if(st != UCS_OK || a.length < bytes)
    {
        r.unmap();
        throw std::runtime_error("ucp_mem_query returned an invalid region");
    }
    if(a.length > r.reserved_)
    {
        auto extra = a.length - r.reserved_;
        reserve_pin(extra);
        r.reserved_ += extra;
    }
    r.base_ = static_cast<std::byte *>(a.address);
    r.bytes_ = a.length;
    return r;
}
Region Region::adopt(ucp_context_h ctx, std::shared_ptr<void> owner, std::uint64_t bytes,
                     ucs_memory_type_t type)
{
    Region r;
    r.context_ = ctx;
    r.owner_ = std::move(owner);
    auto pin = type == UCS_MEMORY_TYPE_HOST ? bytes : 0; // GPU memory is not locked host memory
    reserve_pin(pin);
    r.reserved_ = pin;
    ucp_mem_map_params_t p{};
    p.field_mask = UCP_MEM_MAP_PARAM_FIELD_ADDRESS | UCP_MEM_MAP_PARAM_FIELD_LENGTH |
                   UCP_MEM_MAP_PARAM_FIELD_MEMORY_TYPE;
    p.address = r.owner_.get();
    p.length = bytes;
    p.memory_type = type;
    auto st = ucp_mem_map(ctx, &p, &r.memh_);
    if(st != UCS_OK)
    {
        r.unmap();
        throw std::runtime_error(std::string("ucp_mem_map(adopted): ") + ucs_status_string(st));
    }
    ucp_mem_attr_t a{};
    a.field_mask = UCP_MEM_ATTR_FIELD_ADDRESS | UCP_MEM_ATTR_FIELD_LENGTH;
    st = ucp_mem_query(r.memh_, &a);
    if(st != UCS_OK || a.length < bytes)
    {
        r.unmap();
        throw std::runtime_error("ucp_mem_query returned an invalid adopted region");
    }
    r.base_ = static_cast<std::byte *>(a.address);
    r.bytes_ = a.length;
    return r;
}
void Region::unmap() noexcept
{
    if(memh_)
        ucp_mem_unmap(context_, memh_);
    memh_ = nullptr;
    base_ = nullptr;
    bytes_ = 0;
    owner_.reset();
    if(reserved_)
        pinned.fetch_sub(reserved_);
    reserved_ = 0;
}
std::uint64_t pinned_bytes() noexcept
{
    return pinned.load(std::memory_order_acquire);
}
void register_gpu_runtime(GpuRuntime &r)
{
    registered_gpu = &r;
}
GpuRuntime *gpu_runtime() noexcept
{
    return registered_gpu;
}
std::shared_ptr<void> gpu_storage(int gpu, std::size_t bytes, bool pinned_host,
                                  std::span<GpuEvent> events)
{
    struct Storage final : Owner
    {
        GpuRuntime *runtime = gpu_runtime();
        Allocation memory;
        std::vector<GpuEvent> events;
        ~Storage()
        {
            for(auto event : events)
                runtime->destroy_event(event);
            runtime->release(memory);
        }
    };
    auto storage = std::unique_ptr<Storage>(new Storage);
    storage->events.reserve(events.size());
    storage->memory = pinned_host ? storage->runtime->allocate_pinned(gpu, bytes)
                                  : storage->runtime->allocate(gpu, bytes);
    for(auto &event : events)
        storage->events.push_back(event = storage->runtime->make_event(gpu));
    auto *base = storage->memory.base;
    auto *owner = storage.release();
    return std::shared_ptr<void>(
        base,
        [owner](void *)
        {
            // The transport loop may already have closed. Wait briefly for normal outstanding
            // work; retain storage when completion cannot be established.
            auto deadline = Deadline::clock::now() + std::chrono::seconds(1);
            for(auto event : owner->events)
            {
                GpuEventState state;
                while((state = owner->runtime->query(event)) == GpuEventState::Pending &&
                      Deadline::clock::now() < deadline)
                    std::this_thread::yield();
                if(state != GpuEventState::Done)
                {
                    quarantine().keep(*owner, owner->memory.bytes);
                    return;
                }
            }
            delete owner;
        });
}
} // namespace TangoUcx::transport
