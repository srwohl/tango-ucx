// SPDX-FileCopyrightText: 2026 Copyright contributors to the tango-ucx project
// SPDX-License-Identifier: LGPL-3.0-or-later
// A publisher instance (Pub): its setup, the slots the device fills and posts, the sessions
// that open, receive frames and retire, and the passes of the progress loop that drive them.
// Which session gets which frame is in delivery.cpp.
#include "publisher.h"
#include "trace.h"

#include <algorithm>
#include <bit>
#include <cassert>
#include <chrono>
#include <cstring>
#include <format>
#include <stdexcept>
#include <thread>
#include <utility>

namespace TangoUcx::transport
{
namespace
{
void send_cb(void *, ucs_status_t status, void *arg)
{
    auto *operation = static_cast<OpMeta *>(arg);
    auto *publisher = static_cast<Pub *>(operation->owner);
    if(operation->kind == OpKind::Frame)
        publisher->on_send(operation, status);
    else
        publisher->on_control(operation, status);
}
// Puts an operation in flight and returns what UCX needs to run it. The request lives in the
// operation's own storage, and send_cb is called when it completes.
ucp_request_param_t prepare(OpMeta &operation, std::uint32_t flags = 0)
{
    operation.in_flight = true;
    ucp_request_param_t params{};
    params.op_attr_mask = UCP_OP_ATTR_FIELD_REQUEST | UCP_OP_ATTR_FIELD_CALLBACK |
                          UCP_OP_ATTR_FIELD_USER_DATA | UCP_OP_ATTR_FIELD_FLAGS;
    params.flags = flags;
    params.request = &operation;
    params.cb.send = send_cb;
    params.user_data = &operation;
    return params;
}
// UCX does not call send_cb for an operation that completed at once, so it is called here.
void complete_if_done(OpMeta &operation, ucs_status_ptr_t request)
{
    if(!UCS_PTR_IS_PTR(request))
        send_cb(nullptr, UCS_PTR_STATUS(request), &operation);
}
void ep_error(void *arg, ucp_ep_h, ucs_status_t)
{
    auto *row = static_cast<PubRow *>(arg);
    assert(row && row->pub);
    row->pub->retire(row->row, RetireCause::TransportFailed);
}
} // namespace

Pub::Pub(std::shared_ptr<Engine> engine, Description description, PublisherPlan plan)
    : engine(std::move(engine)), description(std::move(description)), plan(plan)
{
    limits = this->engine->limits;
    instance_id = (random64() >> 8) | 1;
}
bool Pub::closed() const
{
    return engine->stopping.load();
}
void Pub::setup()
{
    records.resize(plan.records_bytes);
    slots = std::make_unique<SourceSlot[]>(plan.slot_count);
    log.bytes = plan.log_bytes;
    if(limits.gpu >= 0)
    {
        std::vector<GpuEvent> events(plan.slot_count);
        source_storage = gpu_storage(limits.gpu, plan.source_bytes, false, events);
        for(std::size_t i = 0; i < events.size(); ++i)
            slots[i].event = events[i];
        gpu_source = Region::adopt(engine->context->get(), source_storage, plan.source_bytes,
                                   UCS_MEMORY_TYPE_CUDA);
        source_base = gpu_source.base();
        source_memh = gpu_source.memh();
    }
    order.resize(plan.slot_count);
    operations.allocate(this, plan, engine->request_bytes);
    grants.reserve(plan.slot_count);
    pull.setup(plan.slot_count);
    copy_sends.assign(plan.copy_count, 0);
    for(std::uint32_t row_index = 0; row_index < plan.row_count; ++row_index)
    {
        rows[row_index].pub = this;
        rows[row_index].row = std::uint8_t(row_index);
    }
    publish_health(); // placement is available even before the first session opens
}
bool Pub::next_posted() const
{
    return !route_blocked && slots_routed < routable() &&
           slots[order[slots_routed % plan.slot_count]].posted.load();
}
// A log's devices write `order` as they claim; `claims`, stored after, says how far it is
// written.
std::uint64_t Pub::routable() const
{
    return log.bytes ? log.claims.load(std::memory_order_acquire) : slots_granted;
}
// Frees the log oldest first: a frame still being sent holds back the ones routed after it.
bool Pub::release_log()
{
    if(!log.bytes || slots_released == slots_routed)
        return false;
    std::uint64_t released = 0;
    auto first = slots_released;
    for(; slots_released < slots_routed; ++slots_released)
    {
        auto &slot = slots[order[slots_released % plan.slot_count]];
        if(slot.sends || slot.routing)
            break;
        slot.in_log = false;
        released = slot.publication.log_end;
    }
    if(slots_released == first)
        return false;
    bool waiting;
    {
        std::lock_guard lock(log.m);
        log.released = released;
        waiting = !log.waiting.empty();
    }
    if(waiting)
        log.room.notify_all();
    return true;
}
bool Pub::quiet() const
{
    if(phase.load() != Phase::Ended)
        return false;
    for(std::uint32_t row_index = 0; row_index < plan.row_count; ++row_index)
    {
        const auto &row = rows[row_index];
        if(row.in_use() && (row.in_flight || row.state == SessionState::Ready))
            return false;
    }
    return true;
}
// A failed GPU source, or a frame no puller received, fails the instance whatever its device
// stated. An instance nobody finished, which the publisher closed, was cancelled.
Outcome Pub::outcome() const
{
    if(source_failed || pull.missing())
        return Outcome::Failed;
    return phase.stated().value_or(Outcome::Cancelled);
}
// The parts' newest revisions are shared. While the next instance is made, the store may hold
// its parts already, and this one's then show none.
wire::StreamMessage Pub::stream_message() const
{
    wire::StreamMessage message{instance_id,         description,     limits.allow_every,
                                limits.max_sessions, instance_number, engine->parts.publisher_id};
    std::lock_guard lock(engine->parts.m);
    const auto &stored = engine->parts.parts;
    for(std::size_t part = 0; part < description.parts.size(); ++part)
        message.part_revisions.push_back(
            part < stored.size() && stored[part].declared.name == description.parts[part].name &&
                    !stored[part].revisions.empty()
                ? stored[part].revisions.back().number
                : 0);
    return message;
}
bool Pub::done() const
{
    return phase.load() == Phase::Ended && std::ranges::none_of(rows, &PubRow::in_use);
}
void Pub::evict_owed()
{
    for(auto row_index : device_holders())
        if(rows[row_index].end != EndNotice::Sent)
            retire(row_index, RetireCause::Evicted);
}
void Pub::retire_all()
{
    for(std::uint32_t row_index = 0; row_index < plan.row_count; ++row_index)
        retire(row_index, RetireCause::InstanceClosing); // a row already retiring stays as it is
}
// source_base and source_memh stay as they are: lent_ring() reads them on another thread, and
// nothing sends from an instance that is done.
void Pub::release_memory() noexcept
{
    if(kept_arena.bytes())
        UCX_TRACE(ArenaReleased, std::uint64_t(kept_arena.base()), kept_arena.bytes());
    gpu_source.unmap();
    kept_arena.unmap();
}
int Pub::find_row(std::uint64_t session) const
{
    for(std::uint32_t row_index = 0; row_index < plan.row_count; ++row_index)
        if(rows[row_index].in_use() && rows[row_index].session == session)
            return int(row_index);
    return -1;
}
int Pub::take_slot(Deadline deadline, std::optional<std::uint64_t> bytes)
{
    auto done = [&] { return phase.load() >= Phase::Finishing || closed(); };
    int slot_index = grants.pop_until(deadline, done);
    if(slot_index >= 0)
        UCX_TRACE(Acquire, instance_id, 0, 0, std::uint32_t(slot_index));
    if(slot_index < 0 || !bytes)
        return slot_index;
    if(!log.bytes)
    {
        slots[slot_index].publication.capacity = *bytes;
        return slot_index;
    }
    return claim(slot_index, *bytes, deadline) ? slot_index : -1;
}
// Claim order is routing order. A slot that gets no room by the deadline still takes its place in
// that order, cancelled with no bytes, so that the loop takes it back.
bool Pub::claim(std::uint32_t slot_index, std::uint64_t bytes, Deadline deadline)
{
    auto &publication = slots[slot_index].publication;
    std::unique_lock lock(log.m);
    bool room = log.waiting.empty() && log.fits(bytes);
    bool wake_next = false;
    if(!room)
    {
        auto ticket = log.tickets++;
        log.waiting.push_back(ticket);
        auto served = [&] { return log.waiting.front() == ticket && log.fits(bytes); };
        auto done = [&] { return served() || phase.load() >= Phase::Finishing || closed(); };
        if(no_deadline(deadline))
            log.room.wait(lock, done);
        else
            log.room.wait_until(lock, deadline, done);
        room = served();
        log.waiting.erase(std::ranges::find(log.waiting, ticket));
        wake_next = !log.waiting.empty(); // the next claim may fit now
    }
    auto start = room ? place(log.claimed, bytes, log.bytes) : log.claimed;
    publication.source_offset = start % log.bytes;
    publication.capacity = room ? bytes : 0;
    log.claimed = start + publication.capacity;
    publication.log_end = log.claimed;
    auto claims = log.claims.load(std::memory_order_relaxed);
    order[claims % plan.slot_count] = std::uint16_t(slot_index);
    log.claims.store(claims + 1, std::memory_order_release);
    lock.unlock();
    if(wake_next)
        log.room.notify_all();
    if(!room)
        cancel_slot(slot_index);
    return room;
}
std::uint64_t Pub::capacity(std::uint32_t slot_index) const
{
    return plan.sizes.opaque ? slots[slot_index].publication.capacity : plan.sizes.frame_bytes;
}
// The finisher stores the phase or `stopping` first. A device that read it before then waits by
// the time this lock is taken, so the notify reaches it.
void Pub::wake_device()
{
    grants.signal();
    if(log.bytes)
    {
        std::lock_guard lock(log.m);
    }
    log.room.notify_all();
}
std::span<std::byte> Pub::payload(std::uint32_t slot_index)
{
    if(limits.gpu >= 0)
        throw std::logic_error("a GPU source slot uses gpu_payload on its GPU stream");
    if(limits.lend_source)
        throw std::logic_error("a lent ring's slot has no memory: publish_from a lent buffer");
    assert(slot_index < plan.slot_count);
    auto offset = log.bytes ? slots[slot_index].publication.source_offset
                            : std::uint64_t(slot_index) * plan.sizes.frame_bytes;
    return {source_at(offset), std::size_t(capacity(slot_index))};
}
void *Pub::gpu_payload(std::uint32_t slot_index, GpuStream stream)
{
    if(limits.gpu < 0 || closed())
        throw std::logic_error("gpu_payload needs an active GPU source slot");
    auto &publication = slots[slot_index].publication;
    if(publication.gpu_accessed && publication.gpu_stream.handle != stream.handle)
        throw std::logic_error("all writes to a source slot use its GPU stream");
    publication.gpu_stream = stream;
    publication.gpu_accessed = true;
    return source_at(std::uint64_t(slot_index) * plan.sizes.frame_bytes);
}
std::span<std::byte> Pub::fields(std::uint32_t slot_index)
{
    assert(slot_index < plan.slot_count);
    return {record(slot_index).fields(), plan.sizes.field_bytes};
}
// Marks a filled slot ready to send. Opaque streams pass the frame's length; array streams do not.
void Pub::publish_slot(std::uint32_t slot_index, std::optional<std::uint64_t> timestamp,
                       std::optional<std::size_t> bytes, std::optional<std::uint32_t> buffer,
                       std::function<void()> done)
{
    assert(slot_index < plan.slot_count);
    if(closed())
        throw std::logic_error("the publisher has closed");
    if(buffer.has_value() != limits.lend_source)
        throw std::logic_error(limits.lend_source ? "a lent ring publishes with publish_from"
                                                  : "publish_from needs a lent ring");
    if(buffer && *buffer >= plan.slot_count)
        throw std::out_of_range(
            std::format("lent buffer {}; the ring has {}", *buffer, plan.slot_count));
    if(bytes.has_value() != plan.sizes.opaque)
        throw std::logic_error(plan.sizes.opaque ? "an opaque stream publishes with publish_bytes"
                                                 : "publish_bytes needs an opaque stream");
    if(auto most = capacity(slot_index); bytes && (!*bytes || *bytes > most))
        throw std::invalid_argument(std::format(
            "a frame of {} bytes; {} 1 to {}", *bytes,
            most == plan.sizes.frame_bytes ? "an opaque frame has" : "this slot holds", most));
    auto &slot = slots[slot_index];
    auto &publication = slot.publication;
    if(limits.gpu >= 0 && !publication.gpu_accessed)
        throw std::logic_error("a GPU source slot needs gpu_payload before publishing");
    publication.payload_bytes = bytes.value_or(plan.sizes.frame_bytes);
    publication.timestamp =
        timestamp.value_or(std::chrono::duration_cast<std::chrono::nanoseconds>(
                               std::chrono::system_clock::now().time_since_epoch())
                               .count());
    if(!log.bytes)
        publication.source_offset =
            std::uint64_t(buffer.value_or(slot_index)) * plan.sizes.frame_bytes;
    publication.done = std::move(done);
    if(!description.parts.empty())
        publication.revision = engine->parts.publish();
    if(publication.gpu_accessed)
        gpu_runtime()->record(slot.event, publication.gpu_stream);
    UCX_TRACE(Publish, instance_id, publication.payload_bytes, 0, slot_index);
    post(slot);
}
void Pub::hand_back(SourceSlot &slot)
{
    if(!slot.publication.done || slot.routing || slot.sends)
        return;
    auto done = std::move(slot.publication.done);
    slot.publication.done = nullptr;
    done();
}
// Gives a slot back unpublished. It is still posted because the loop takes slots in grant order.
void Pub::cancel_slot(std::uint32_t slot_index)
{
    assert(slot_index < plan.slot_count);
    auto &slot = slots[slot_index];
    auto &publication = slot.publication;
    publication.cancel = true;
    if(publication.gpu_accessed)
        gpu_runtime()->record(slot.event, publication.gpu_stream);
    UCX_TRACE(Cancel, instance_id, 0, 0, slot_index);
    post(slot);
}
// Hands a slot to the loop, and ends the loop's wait. The store is sequentially consistent, as
// Wake asks.
void Pub::post(SourceSlot &slot)
{
    slot.posted.store(true);
    engine->wake.notify();
}

void Pub::send_control(std::uint32_t row_index, OpKind kind, std::uint8_t message_id,
                       std::span<const std::byte> encoded)
{
    assert(kind == OpKind::Ready || kind == OpKind::End);
    auto &operation = *operations.control(row_index, kind); // each is sent once per session
    assert(!operation.in_flight);
    auto header = operations.header(&operation);
    assert(encoded.size() <= header.size());
    std::memcpy(header.data(), encoded.data(), encoded.size());
    auto &row = rows[row_index];
    ++row.in_flight;
    auto params = prepare(operation);
    complete_if_done(operation, ucp_am_send_nbx(row.ep, message_id, header.data(), encoded.size(),
                                                nullptr, 0, &params));
}
// A puller that left did not see the whole series: its End says Cancelled, and not the set's
// missing frames, which are not its own.
void Pub::send_end(std::uint32_t row_index)
{
    auto &row = rows[row_index];
    bool left = pull.leaving().has(row_index);
    wire::EndMessage end_message{row.session,
                                 row.ring.sent,
                                 next_frame_index,
                                 row.reason,
                                 row.delivery == Delivery::Pull && !left ? pull.missing() : 0,
                                 std::uint8_t(left ? Outcome::Cancelled : outcome())};
    auto encoded = wire::encode(end_message);
    send_control(row_index, OpKind::End, wire::End, encoded);
    UCX_TRACE(EndOut, row.session, row.ring.sent);
    row.end = EndNotice::Sent;
    if(row.state == SessionState::Ready)
        row.state = SessionState::Ended;
}
// The close is forced because UCX keeps a gracefully closed endpoint that its peer connected back
// to, with the peer's shared memory mapped, until the worker is destroyed.
void Pub::start_teardown(std::uint32_t row_index, OpKind kind)
{
    assert(kind == OpKind::Flush || kind == OpKind::Close);
    auto &operation = *operations.control(row_index, kind); // teardown starts each step once
    assert(!operation.in_flight);
    auto &row = rows[row_index];
    row.teardown = kind == OpKind::Flush ? Teardown::Flushing : Teardown::Closing;
    auto params = prepare(operation, kind == OpKind::Close ? UCP_EP_CLOSE_FLAG_FORCE : 0);
    complete_if_done(operation, kind == OpKind::Flush ? ucp_ep_flush_nbx(row.ep, &params)
                                                      : ucp_ep_close_nbx(row.ep, &params));
}

const std::vector<PartRevision> &Pub::parts_named(std::uint64_t revision)
{
    if(named_for == revision && revision != UINT64_MAX)
        return named_parts;
    auto &store = engine->parts;
    std::lock_guard lock(store.m);
    named_parts.clear();
    // A draining instance's description may no longer be the store's: it sends no part then.
    if(store.parts.size() == description.parts.size())
        for(std::size_t part = 0; part < store.parts.size(); ++part)
        {
            const auto *named = store.named(part, revision);
            named_parts.push_back(named ? *named : PartRevision{});
        }
    named_for = revision;
    return named_parts;
}
bool Pub::holds_parts(std::uint32_t row_index, const std::vector<PartRevision> &named)
{
    auto &row = rows[row_index];
    for(std::uint32_t part = 0; part < named.size(); ++part)
    {
        auto number = named[part].number;
        if(!number || row.held[part][0] == number || row.held[part][1] == number)
            continue;
        if(!row.part_sending.number && row.ep)
            send_part(row_index, part, named[part]);
        return false;
    }
    return true;
}
std::optional<std::uint32_t> Pub::parts_before(const SourceSlot &slot, Recipients &to)
{
    if(description.parts.empty())
        return {};
    const auto &named = parts_named(slot.publication.revision);
    std::optional<std::uint32_t> waits_for;
    for(auto row_index : to.send | to.copy)
    {
        if(holds_parts(row_index, named))
            continue;
        if(latest.members().has(row_index))
        {
            to.send.remove(row_index);
            to.copy.remove(row_index);
            to.skip.add(row_index);
        }
        else if(!waits_for)
            waits_for = row_index;
    }
    return waits_for;
}
// In the order frames need them: a revision older than the next frame names is never sent ahead,
// so it does not push out of a session's two the one that frame needs.
void Pub::parts_ahead()
{
    if(description.parts.empty())
        return;
    const auto &named = parts_named(engine->parts.floor());
    for(auto row_index : ready_rows)
        if(rows[row_index].state == SessionState::Ready && !rows[row_index].part_sending.number)
            holds_parts(row_index, named);
}
bool Pub::parts_before_end(std::uint32_t row_index)
{
    return description.parts.empty() || holds_parts(row_index, parts_named(UINT64_MAX));
}
// Sent from host memory, by rendezvous: its send completes once the subscriber has the bytes,
// and the frame that names it goes only then.
void Pub::send_part(std::uint32_t row_index, std::uint32_t part, const PartRevision &revision)
{
    auto &row = rows[row_index];
    auto &operation = *operations.control(row_index, OpKind::Part);
    assert(!operation.in_flight && !row.part_sending.number);
    row.part_sending = revision;
    row.part_sending_index = part;
    ++row.parts_sent;
    const auto &bytes = *revision.bytes;
    auto encoded =
        wire::encode(wire::PartMessage{row.session, part, revision.number, bytes.size()});
    auto header = operations.header(&operation);
    assert(encoded.size() <= header.size());
    std::memcpy(header.data(), encoded.data(), encoded.size());
    ++row.in_flight;
    auto params = prepare(operation, bytes.empty() ? 0 : UCP_AM_SEND_FLAG_RNDV);
    params.op_attr_mask |= UCP_OP_ATTR_FIELD_MEMORY_TYPE;
    params.memory_type = UCS_MEMORY_TYPE_HOST;
    complete_if_done(operation, ucp_am_send_nbx(row.ep, wire::Part, header.data(), encoded.size(),
                                                bytes.data(), bytes.size(), &params));
}
void Pub::send_frame(std::uint32_t slot_index, std::uint32_t row_index, std::int64_t now, int copy)
{
    auto &row = rows[row_index];
    auto &slot = slots[slot_index];
    const auto &publication = slot.publication;
    auto &operation = *operations.frame(slot_index, row_index);
    auto frame_record = record(slot_index);
    wire::FrameMessage frame_message{};
    frame_message.session = row.session;
    frame_message.sequence = row.ring.sent;
    frame_message.payload_bytes = publication.payload_bytes;
    // A packed ring's frame is placed by the publisher, which says where; any other states 0.
    frame_message.position = row.ring.next_position(publication.payload_bytes);
    frame_message.index = frame_record.index();
    frame_message.timestamp_ns = frame_record.timestamp();
    frame_message.revision = publication.revision;
    frame_message.record_bytes = plan.sizes.padded_field_bytes;
    std::memcpy(frame_message.record.data(), frame_record.fields(), frame_message.record_bytes);
    auto header = operations.header(&operation);
    auto header_bytes = wire::encode_into(header, frame_message);
    assert(header_bytes); // the plan sizes each header for the largest Frame
    operation.sent_ns = now;
    operation.copy = copy;
    row.last_send_ns = now;
    UCX_TRACE(Send, row.session, frame_message.index, frame_message.sequence, slot_index);
    row.ring.record_send(frame_message.position, publication.payload_bytes);
    ++row.in_flight;
    auto offset = publication.source_offset;
    if(copy >= 0)
    {
        ++copy_sends[copy];
        offset = plan.log_bytes + std::uint64_t(copy) * plan.sizes.frame_bytes;
    }
    else
        ++slot.sends;
    // An eager frame cannot land in GPU memory.
    auto params = prepare(operation, row.gpu || limits.gpu >= 0 ? UCP_AM_SEND_FLAG_RNDV : 0);
    params.op_attr_mask |= UCP_OP_ATTR_FIELD_MEMH | UCP_OP_ATTR_FIELD_MEMORY_TYPE;
    params.memh = source_memh;
    params.memory_type = limits.gpu >= 0 ? UCS_MEMORY_TYPE_CUDA : UCS_MEMORY_TYPE_HOST;
    complete_if_done(operation,
                     ucp_am_send_nbx(row.ep, wire::Frame, header.data(), header_bytes,
                                     source_at(offset), publication.payload_bytes, &params));
}
// UCX calls a completion once, and never for an operation that completed at once, which
// complete_if_done completes instead: each completes once.
void Pub::on_send(OpMeta *operation, ucs_status_t status)
{
    assert(operation->in_flight);
    operation->in_flight = false;
    std::uint32_t row_index = operation->row;
    std::uint32_t slot_index = operation->slot;
    assert(slot_index < plan.slot_count);
    auto &row = rows[row_index];
    UCX_TRACE(SendDone, row.session, std::uint64_t(std::int64_t(status)), 0, slot_index);
    count_down(row.in_flight);
    if(operation->copy >= 0)
        count_down(copy_sends[operation->copy]);
    else if(count_down(slots[slot_index].sends) == 0)
        hand_back(slots[slot_index]);
    auto transfer_ns = now_ns() - operation->sent_ns;
    row.transfer_max_ns = std::max(row.transfer_max_ns, transfer_ns);
    row.transfer_sum_ns += transfer_ns;
    if(status != UCS_OK && status != UCS_ERR_CANCELED)
        retire(row_index,
               status == UCS_ERR_REJECTED ? RetireCause::Protocol : RetireCause::TransportFailed);
}
void Pub::on_control(OpMeta *operation, ucs_status_t status)
{
    assert(operation->in_flight);
    operation->in_flight = false;
    auto row_index = operation->row;
    auto &row = rows[row_index];
    switch(operation->kind)
    {
        case OpKind::Ready:
        case OpKind::End:
            count_down(row.in_flight);
            if(status != UCS_OK && status != UCS_ERR_CANCELED && row.live())
                retire(row_index, RetireCause::TransportFailed);
            return;
        case OpKind::Part:
        {
            count_down(row.in_flight);
            auto sent = std::exchange(row.part_sending, {});
            if(status == UCS_OK)
            {
                // As the subscriber keeps them: the two highest revisions it received.
                auto &held = row.held[row.part_sending_index];
                if(sent.number > held[0])
                    held = {sent.number, held[0]};
                else if(sent.number > held[1] && sent.number != held[0])
                    held[1] = sent.number;
            }
            else if(status != UCS_ERR_CANCELED && row.live())
                retire(row_index, RetireCause::TransportFailed);
            return;
        }
        case OpKind::Flush:
            if(row.teardown == Teardown::Flushing) // a late close may have overtaken it
                row.teardown = Teardown::Flushed;
            return;
        case OpKind::Close:
            row.teardown = Teardown::Closed;
            row.ep = nullptr;
            return;
        case OpKind::Frame:
            return;
    }
}
namespace
{
// What a cause of retirement means for the session: the reason its End gives, whether it is sent
// End at all, and whether it counts as failed, which UcxFailedEvery reports for the sessions that
// hold the device.
struct Retirement
{
    wire::Reason reason;
    bool end_due;
    bool failed;
};
constexpr Retirement retirement(RetireCause cause)
{
    switch(cause)
    {
        case RetireCause::CloseCommand:
        case RetireCause::Abandoned:
            return {.reason = wire::Closing, .end_due = false, .failed = false};
        case RetireCause::TransportFailed: // nothing can reach the subscriber
            return {.reason = wire::Closing, .end_due = false, .failed = true};
        case RetireCause::Protocol:
        case RetireCause::SourceFailed:
            return {.reason = wire::Protocol, .end_due = true, .failed = true};
        case RetireCause::Evicted:
            return {.reason = wire::Evicted, .end_due = true, .failed = true};
        case RetireCause::InstanceClosing: // the subscriber learns why its session ended
            return {.reason = wire::Closing, .end_due = true, .failed = false};
    }
    return {.reason = wire::Closing, .end_due = false, .failed = false};
}
} // namespace
// A live session leaves: it stops receiving frames, holds no room any more, and its row is
// torn down by retire_pass. A row already retiring, or free, is left as it is.
void Pub::retire(std::uint32_t row_index, RetireCause cause)
{
    assert(row_index < plan.row_count);
    auto &row = rows[row_index];
    if(!row.live())
        return;
    UCX_TRACE(Retire, row.session, std::uint64_t(cause));
    bool held_device = leave_delivery(row);
    ready_rows.remove(row_index);
    auto effect = retirement(cause);
    if(effect.failed && held_device)
        ++failed_every;
    row.state = SessionState::Retiring;
    row.reason = effect.reason;
    row.retired_ns = now_ns();
    if(row.end != EndNotice::Sent)
        row.end = effect.end_due ? EndNotice::Due : EndNotice::NotDue;
    count_holding();
}
void Pub::count_holding()
{
    holding.store(device_holders().size(), std::memory_order_release);
}
// Why an Open is refused, or Ok. The checks run in order and the first that fails decides.
wire::Status Pub::check_open(const wire::OpenMessage &open_message) const
{
    bool holds_device = wire::holds_device(open_message.delivery);
    if(open_message.instance_id != instance_id)
        return wire::InstanceId;
    auto current = phase.load();
    if(current >= Phase::Finishing)
        return wire::Finished;
    if(holds_device && !limits.allow_every)
        return wire::EveryRefused;
    // Every promises each frame, so it joins before the start. A puller joins the rotation of a
    // set that was there at the start, for ranges not yet taken.
    if(current == Phase::Started && (open_message.delivery == Delivery::Every ||
                                     (open_message.delivery == Delivery::Pull && !pull.range())))
        return wire::Started;
    if(find_row(open_message.session) >= 0)
        return wire::Malformed; // the session id is already in use
    if(plan.sizes.opaque && open_message.ring_bytes < 2 * plan.sizes.frame_bytes)
        return wire::Malformed; // a packed ring must hold two of the largest frame
    return open_message.delivery == Delivery::Pull ? pull.check_open(open_message) : wire::Ok;
}
void Pub::close(ControlEntry &entry)
{
    int row_index = find_row(entry.in.close.session);
    if(row_index < 0 || rows[row_index].close_reply)
    {
        engine->control.reply(entry, {wire::UnknownSession});
        return;
    }
    // A ready puller that leaves stays until the ranges it holds are sent (end_leavers). Any
    // other leave is a Close.
    if(entry.in.close.leave && pull.has(row_index) && rows[row_index].state == SessionState::Ready)
    {
        pull.leave(*this, row_index);
        engine->control.reply(entry, {wire::Ok});
        return;
    }
    rows[row_index].close_reply = &entry;
    retire(row_index, RetireCause::CloseCommand);
}
void Pub::open(ControlEntry &entry)
{
    auto &control = engine->control;
    auto &worker = engine->worker;
    const auto &open_message = *entry.in.open;
    auto status = check_open(open_message);
    std::uint32_t row_index = 0;
    while(row_index < plan.row_count && rows[row_index].in_use())
        ++row_index;
    if(status == wire::Ok && row_index == plan.row_count)
        status = wire::NoSession;
    if(status != wire::Ok)
    {
        control.reply(entry, {status});
        return;
    }
    auto &row = rows[row_index];
    row = PubRow{};
    row.pub = this;
    row.row = std::uint8_t(row_index);
    row.ordinal = ++ordinals;
    row.delivery = open_message.delivery;
    row.ring.depth = open_message.depth;
    row.ring.bytes = plan.sizes.opaque ? open_message.ring_bytes : 0;
    row.gpu = open_message.gpu;
    row.session = open_message.session;
    row.min_interval_ns =
        std::int64_t(std::min<std::uint64_t>(open_message.min_interval_ns, INT64_MAX));
    if(log.bytes && open_message.delivery == Delivery::Latest && !row.min_interval_ns)
        row.min_interval_ns = k_latest_interval_ns;
    row.label.set({open_message.label.data(), open_message.label_bytes});
    // The revisions it holds from this publisher are not sent again; from another, all are.
    if(open_message.publisher_id == engine->parts.publisher_id)
        for(const auto &held : std::span(open_message.held).first(open_message.held_count))
        {
            auto part = std::ranges::find(description.parts,
                                          std::string_view(held.name.data(), held.name_bytes),
                                          &PartDescription::name);
            if(part == description.parts.end())
                continue;
            auto &revisions = row.held[part - description.parts.begin()];
            if(held.revision > revisions[0])
                revisions = {held.revision, revisions[0]};
            else if(held.revision > revisions[1] && held.revision != revisions[0])
                revisions[1] = held.revision;
        }
    try
    {
        row.ep = worker->endpoint({open_message.address.data(), open_message.address_bytes}, &row,
                                  ep_error);
    }
    catch(const std::exception &error)
    {
        wire::Reply refused{wire::Endpoint};
        std::string_view why = error.what();
        refused.detail_bytes = std::uint8_t(std::min(why.size(), refused.detail.size()));
        std::memcpy(refused.detail.data(), why.data(), refused.detail_bytes);
        control.reply(entry, refused);
        return;
    }
    // The subscriber set up its ring and handlers before it sent Open, so it is ready now.
    row.state = SessionState::Ready;
    row.transport.n = std::uint8_t(worker->transports(row.ep, row.transport.c));
    row.network_devices = endpoint_network_devices(row.ep);
    last_topology_ns = 0;
    ready_rows.add(row_index);
    join_delivery(row_index, open_message);
#ifdef TANGO_UCX_TRACE
    {
        std::uint64_t label[2] = {};
        std::memcpy(label, row.label.view().data(),
                    std::min(row.label.view().size(), sizeof label));
        UCX_TRACE(Open, row.session, instance_id, row.ring.depth,
                  std::uint32_t(open_message.delivery));
        UCX_TRACE(Label, row.session, label[0], label[1]);
    }
#endif
    count_holding(); // before the reply, so a subscriber that has its reply is counted
    auto encoded = wire::encode(wire::SessionMessage{row.session});
    send_control(row_index, OpKind::Ready, wire::Ready, encoded);
    parts_ahead();
    wire::Reply reply{wire::Ok};
    auto address = worker->address();
    reply.address_bytes = std::uint16_t(address.size());
    std::memcpy(reply.address.data(), address.data(), address.size());
    // The subscriber gave up waiting for the reply, so nobody will use the session.
    if(!control.reply(entry, reply))
        retire(row_index, RetireCause::Abandoned);
}
// Takes back the grants the device never picked up, after finish(). The grant ring is first in,
// first out, so the grants still in it are the newest. Their slots become free, and their frame
// indices leave the window, so no session holds room for them.
void Pub::unissue_grants()
{
    // The grants the device has not taken. It may take one meanwhile: that one stays granted.
    std::uint32_t queued = 0;
    for(int slot_index; (slot_index = grants.try_pop()) >= 0; ++queued)
    {
        UCX_TRACE(Ungrant, instance_id, 0, 0, std::uint32_t(slot_index));
        slots[slot_index].granted = false;
    }
    slots_granted -= queued;
}
// Routes the posted slots in grant order and, once a finishing instance has routed every slot,
// ends it and sends its sessions End.
bool Pub::route_pass(std::int64_t now)
{
    if(phase.load() >= Phase::Finishing)
        unissue_grants();
    route_blocked.reset();
    bool work = false;
    while(slots_routed < routable() && route_next(now))
        work = true;
    if(phase.load() == Phase::Finishing && slots_routed == slots_granted)
    {
        phase.end();
        UCX_TRACE(Phase, instance_id, 3);
    }
    end_leavers();
    if(phase.load() == Phase::Ended)
        send_ends();
    check_members();
    return work;
}
// A puller that left is sent End once no range it holds has a frame to come, or none can come
// any more, and nothing is in flight. It does not wait for the set, and leaves the set then.
void Pub::end_leavers()
{
    for(auto row_index : pull.leaving())
    {
        auto &row = rows[row_index];
        if(row.state != SessionState::Ready || row.in_flight ||
           (phase.load() != Phase::Ended && pull.owes(*this, row_index)) ||
           !parts_before_end(row_index))
            continue;
        send_end(row_index);
        pull.remove(row, phase.was_started());
        count_holding();
    }
}
// Routes the slot of the oldest grant not yet routed, once the device has posted it and its
// writes are done. False while it waits for either.
bool Pub::route_next(std::int64_t now)
{
    auto slot_index = order[slots_routed % plan.slot_count];
    auto &slot = slots[slot_index];
    if(!slot.posted.load(std::memory_order_acquire))
        return false;
    auto source = source_state(slot);
    if(source == GpuEventState::Pending)
        return false;
    if(source == GpuEventState::Failed)
        fail_source(slot);
    PubRow *puller = nullptr;
    Recipients to;
    if(!slot.publication.cancel)
    {
        auto waits_for = admit(slot, puller);
        if(!waits_for)
        {
            to = recipients(slot, puller, now);
            waits_for = parts_before(slot, to);
        }
        if(waits_for)
        {
            route_blocked = waits_for;
            route_blocked_bytes = slot.publication.payload_bytes;
            return false;
        }
    }
    slot.posted.store(false, std::memory_order_relaxed);
    slot.granted = false;
    slot.in_log = log.bytes != 0;
    if(slot.publication.cancel)
    {
        UCX_TRACE(RouteCancelled, instance_id, 0, 0, slot_index);
        ++slots_routed; // it uses no frame index, and goes to nobody
    }
    else
    {
        ++slots_routed;
        route_frame(slot_index, to, now);
    }
    if(slot.publication.revision) // the parts it named may go once no other frame names them
        engine->parts.routed(slot.publication.revision);
    return true;
}
// Whether the device's writes to a posted slot are done: a host source's are, and a GPU source's
// once the event recorded on its stream has completed, or failed.
GpuEventState Pub::source_state(const SourceSlot &slot) const
{
    if(!slot.publication.gpu_accessed)
        return GpuEventState::Done;
    return gpu_runtime()->query(slot.event);
}
// A GPU source event failed, so the slot's payload cannot be trusted: its frame is sent nowhere,
// the instance finishes, and every live session retires.
void Pub::fail_source(SourceSlot &slot)
{
    source_failed = true;
    if(phase.finish(Outcome::Failed))
        UCX_TRACE(Phase, instance_id, 2);
    slot.publication.cancel = true;
    for(std::uint32_t row_index = 0; row_index < plan.row_count; ++row_index)
        if(rows[row_index].live())
            retire(row_index, RetireCause::SourceFailed);
}
// Gives a published frame the next frame index and sends it to its recipients. The latest
// sessions sent a copy share one, and skip the frame when every copy is still being sent.
void Pub::route_frame(std::uint32_t slot_index, const Recipients &to, std::int64_t now)
{
    auto &slot = slots[slot_index];
    auto slot_record = record(slot_index);
    slot_record.set_index(next_frame_index);
    slot_record.set_timestamp(slot.publication.timestamp);
    int copy = -1;
    auto skip = to.skip;
    if(!to.copy.empty())
    {
        auto free = std::ranges::find(copy_sends, 0u);
        if(free == copy_sends.end())
            skip = skip | to.copy;
        else
        {
            copy = int(free - copy_sends.begin());
            std::memcpy(source_at(plan.log_bytes + std::uint64_t(copy) * plan.sizes.frame_bytes),
                        source_at(slot.publication.source_offset), slot.publication.payload_bytes);
        }
    }
    UCX_TRACE(Route, instance_id, next_frame_index,
              to.send.size() + (copy >= 0 ? to.copy.size() : 0), slot_index);
    for(auto skipper : skip)
    {
        UCX_TRACE(Skip, rows[skipper].session, next_frame_index);
        ++skipped;
        ++rows[skipper].skipped;
    }
    ++next_frame_index;
    // A send may complete at once: the buffer goes back only after the last is issued.
    slot.routing = true;
    for(auto recipient : to.send)
        send_frame(slot_index, recipient, now);
    if(copy >= 0)
        for(auto recipient : to.copy)
            send_frame(slot_index, recipient, now, copy);
    slot.routing = false;
    hand_back(slot);
}
// Sends End to each ready session of an ended instance once it has nothing in flight. A puller's
// End waits for the whole set (PullSet::end_waits).
void Pub::send_ends()
{
    auto end_waits = pull.end_waits(*this);
    for(std::uint32_t row_index = 0; row_index < plan.row_count; ++row_index)
    {
        auto &row = rows[row_index];
        if(row.state == SessionState::Ready && row.in_flight == 0 && !end_waits.has(row_index) &&
           parts_before_end(row_index))
            send_end(row_index);
    }
}
bool Pub::grant_pass()
{
    bool work = release_log();
    if(phase.load() != Phase::Started)
        return work;
    blocked.reset();
    for(;;)
    {
        int slot_index = -1;
        for(std::uint32_t i = 0; i < plan.slot_count; ++i)
        {
            auto candidate = (scan + i) % plan.slot_count;
            if(slots[candidate].state() == SlotState::Free && !slots[candidate].in_log)
            {
                slot_index = candidate;
                break;
            }
        }
        if(slot_index < 0)
            break;
        blocked = reserve_grant();
        if(blocked)
            break;
        // Only a grant moves the scan on, so grants go round the ring in order.
        scan = (std::uint32_t(slot_index) + 1) % plan.slot_count;
        // Each grant starts a fresh publication, which the device fills once it acquires the
        // slot. It is cleared before the push, which hands the slot to the device.
        slots[slot_index].publication = {};
        slots[slot_index].granted = true;
        if(!log.bytes) // a log's devices put their slots in order as they claim
            order[slots_granted % plan.slot_count] = slot_index;
        UCX_TRACE(Grant, instance_id, 0, 0, std::uint32_t(slot_index));
        grants.push(slot_index);
        ++slots_granted;
        work = true;
    }
    check_members();
    return work;
}
bool Pub::retire_pass(std::int64_t now)
{
    bool work = false;
    for(std::uint32_t row_index = 0; row_index < plan.row_count; ++row_index)
    {
        auto &row = rows[row_index];
        if(row.state != SessionState::Retiring)
            continue;
        if(row.end == EndNotice::Due && row.in_flight == 0 && row.ep)
        {
            send_end(row_index);
            work = true;
            continue;
        }
        bool late = now - row.retired_ns > k_close_ns;
        bool unclosed = row.ep && row.teardown < Teardown::Closing;
        bool idle = row.in_flight == 0;
        // A flush follows the row's last send and a close follows the flush. A late row is
        // closed at once, whatever it still has in flight.
        if(unclosed && (late || (row.teardown == Teardown::Flushed && idle)))
        {
            start_teardown(row_index, OpKind::Close);
            work = true;
        }
        else if(unclosed && row.teardown == Teardown::None && idle)
        {
            start_teardown(row_index, OpKind::Flush);
            work = true;
        }
        if(row.teardown == Teardown::Closed && row.in_flight == 0 &&
           !operations.control(row_index, OpKind::Flush)->in_flight &&
           !operations.control(row_index, OpKind::Close)->in_flight)
        {
            if(row.close_reply)
            {
                engine->control.reply(*row.close_reply, {wire::Ok});
                row.close_reply = nullptr;
            }
            row.state = SessionState::Free;
            row.end = EndNotice::NotDue;
            row.teardown = Teardown::None;
            work = true;
        }
        else if(row.teardown >= Teardown::Closing &&
                now - row.retired_ns > k_close_ns + k_quarantine_ns)
        {
            quarantine_owner();
            return work;
        }
    }
    return work;
}
// The row the device is waiting for, if it is waiting: it has taken every grant, or the log has
// no room for a frame of the maximum, and the last grant pass stopped at this row although a slot
// was free, or the next frame to route waits for it. That is the pressure Health reports.
// An idle device has a grant to take, and after finish() the device waits for no grant. A begin
// that waits for a finished instance waits as acquire does: for the row the next frame to route
// waits for.
std::optional<std::uint32_t> Pub::pressure_row() const
{
    if(begin_waits && phase.load() != Phase::Started)
        return route_blocked;
    if(phase.load() != Phase::Started || (!grants.empty() && !log.full(plan.sizes.frame_bytes)))
        return {};
    return blocked ? blocked : route_blocked;
}
// Eviction counts only while the device waits, for the rows that hold that pressure (blocks).
void Pub::timer_pass(std::int64_t now)
{
    parts_ahead();
    auto pressure = pressure_row();
    auto timeout = std::chrono::nanoseconds(limits.pressure_timeout).count();
    for(std::uint32_t row_index = 0; row_index < plan.row_count; ++row_index)
    {
        auto &row = rows[row_index];
        if(!blocks(row_index, pressure))
            row.blocked_since_ns = 0;
        else if(!row.blocked_since_ns)
            row.blocked_since_ns = now;
        else if(timeout && now - row.blocked_since_ns > timeout)
            retire(row_index, RetireCause::Evicted);
    }
#ifdef TANGO_UCX_TRACE
    auto pressing = pressure ? rows[*pressure].session : 0;
    if(pressing != traced_pressure)
    {
        traced_pressure = pressing;
        UCX_TRACE(Pressure, instance_id, pressing);
    }
#endif
    publish_health();
}
void Pub::publish_health()
{
    auto now = now_ns();
    if(!last_topology_ns || now - last_topology_ns >= 1'000'000'000LL)
    {
        last_topology_ns = now;
        sample_topology(topology, limits.gpu >= 0 ? nullptr : source_base, plan.source_bytes);
        topology.network_devices.clear();
        for(const auto &row : rows)
            if(row.in_use())
                for(const auto &device : row.network_devices)
                    if(!std::ranges::any_of(topology.network_devices, [&](const auto &known)
                                            { return known.name == device.name; }))
                        topology.network_devices.push_back(device);
        topology_copy.write(topology);
    }
    Observation observation;
    observation.frames = next_frame_index;
    observation.skipped = skipped;
    observation.missing = pull.missing();
    observation.failed_every = failed_every;
    observation.source_failed = source_failed;
    auto pressure = pressure_row();
    observation.pressure_from = pressure ? rows[*pressure].ordinal : 0;
    for(const auto &slot : std::span(slots.get(), plan.slot_count))
    {
        observation.slots_free += slot.state() == SlotState::Free && !slot.in_log;
        observation.slots_held += slot.state() == SlotState::Granted;
    }
    observation.memory_hooks = engine->memory_hooks;
    for(const auto &row : rows)
        if(row.in_use())
            observation.rows[observation.count++] = {
                row.ordinal,
                row.ring.depth,
                std::uint32_t(row.ring.room(plan.sizes.frame_bytes)),
                row.delivery,
                row.state == SessionState::Retiring,
                row.ring.sent,
                row.skipped,
                row.transfer_max_ns,
                row.ring.sent ? row.transfer_sum_ns / std::int64_t(row.ring.sent) : 0,
                row.label,
                row.transport,
                row.passes,
                row.parts_sent};
    health_copy.write(observation);
}
void Pub::quarantine_owner()
{
    if(quarantined)
        return;
    UCX_TRACE(Quarantined, instance_id);
    quarantined = true;
    engine->tainted = true;
    self_keep = shared_from_this();
    quarantine().keep(*this, plan.charge);
}
} // namespace TangoUcx::transport
