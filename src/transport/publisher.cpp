// SPDX-FileCopyrightText: 2026 Copyright contributors to the tango-ucx project
// SPDX-License-Identifier: LGPL-3.0-or-later
// The public Publisher and Slot, which hand their work to the instance and the engine, and the
// Ucx commands.
#include "publisher.h"
#include "trace.h"

#include <nlohmann/json.hpp>

#include <algorithm>
#include <bit>
#include <cassert>
#include <chrono>
#include <cstring>
#include <format>
#include <stdexcept>
#include <thread>
#include <utility>

namespace TangoUcx
{
Slot::Slot(std::shared_ptr<transport::Pub> pub, std::uint32_t index)
    : state_(std::move(pub)), index_(index), active_(true)
{
}
Slot::Slot(Slot &&other) noexcept
    : state_(std::move(other.state_)), index_(other.index_),
      active_(std::exchange(other.active_, false))
{
}
Slot &Slot::operator=(Slot &&other) noexcept
{
    if(this != &other)
    {
        if(active_)
            if(auto pub = state_)
                pub->cancel_slot(index_);
        state_ = std::move(other.state_);
        index_ = other.index_;
        active_ = std::exchange(other.active_, false);
    }
    return *this;
}
Slot::~Slot()
{
    if(active_)
        if(auto pub = state_)
            pub->cancel_slot(index_);
}
std::span<std::byte> Slot::payload()
{
    if(auto pub = active_ ? state_ : nullptr; pub && !pub->closed())
        return pub->payload(index_);
    return {};
}
std::span<std::byte> Slot::fields()
{
    if(auto pub = active_ ? state_ : nullptr; pub && !pub->closed())
        return pub->fields(index_);
    return {};
}
void Slot::publish(std::optional<std::uint64_t> timestamp) &&
{
    if(!active_)
        throw std::logic_error("slot already published");
    if(auto pub = state_)
        pub->publish_slot(index_, timestamp, {});
    active_ = false;
    state_.reset();
}
void *Slot::gpu_payload(GpuStream stream)
{
    if(!active_ || !state_)
        throw std::logic_error("gpu_payload needs an active GPU source slot");
    return state_->gpu_payload(index_, stream);
}
std::size_t Slot::payload_bytes() const
{
    if(!active_ || !state_)
        throw std::logic_error("payload_bytes needs an active source slot");
    return state_->capacity(index_);
}
void Slot::publish_bytes(std::size_t bytes, std::optional<std::uint64_t> timestamp) &&
{
    if(!active_)
        throw std::logic_error("slot already published");
    if(auto pub = state_)
        pub->publish_slot(index_, timestamp, bytes);
    active_ = false;
    state_.reset();
}
void Slot::publish_from(std::uint32_t buffer, std::function<void()> done,
                        std::optional<std::size_t> bytes, std::optional<std::uint64_t> timestamp) &&
{
    if(!active_)
        throw std::logic_error("slot already published");
    if(auto pub = state_)
        pub->publish_slot(index_, timestamp, bytes, buffer, std::move(done));
    active_ = false;
    state_.reset();
}
Publisher::Publisher(PublisherLimits limits)
    : p_(std::make_shared<transport::Engine>(std::move(limits)))
{
    p_->start();
}
// Constructed once the delegated constructor returns: a refused description stops the engine.
Publisher::Publisher(Description description, PublisherLimits limits) : Publisher(std::move(limits))
{
    begin(std::move(description), Deadline::max()); // no earlier instance to wait for
}
Publisher::Publisher(Publisher &&) noexcept = default;
Publisher &Publisher::operator=(Publisher &&other) noexcept
{
    if(this != &other)
    {
        if(p_)
            p_->stop();
        p_ = std::move(other.p_);
    }
    return *this;
}
Publisher::~Publisher()
{
    if(p_)
        p_->stop();
}
void Publisher::begin(Description description, Deadline deadline)
{
    if(!p_)
        throw std::logic_error("moved publisher");
    p_->begin(std::move(description), deadline);
}
std::optional<Slot> Publisher::acquire(Deadline deadline)
{
    auto pub = p_ ? p_->instance() : nullptr;
    if(pub && pub->plan.sizes.opaque)
        throw std::logic_error("an opaque stream's acquire gives the frame's size");
    if(!pub || pub->phase.load() >= transport::Phase::Finishing)
        return {};
    int slot_index = pub->take_slot(deadline, {});
    if(slot_index < 0)
        return {};
    return Slot(std::move(pub), slot_index);
}
std::optional<Slot> Publisher::acquire(Deadline deadline, std::size_t bytes)
{
    auto pub = p_ ? p_->instance() : nullptr;
    if(pub && !pub->plan.sizes.opaque)
        throw std::logic_error("acquire with a size needs an opaque stream");
    if(pub && (!bytes || bytes > pub->plan.sizes.frame_bytes))
        throw std::invalid_argument(std::format("a frame of {} bytes; an opaque frame has 1 to {}",
                                                bytes, pub->plan.sizes.frame_bytes));
    if(!pub || pub->phase.load() >= transport::Phase::Finishing)
        return {};
    int slot_index = pub->take_slot(deadline, bytes);
    if(slot_index < 0)
        return {};
    return Slot(std::move(pub), slot_index);
}
namespace
{
// A consumer that silently lacks a part is the failure retained parts are for.
void check_parts_written(const transport::Engine &engine)
{
    if(auto name = engine.parts.unwritten())
        throw std::logic_error(
            std::format("part '{}' was never written: write it before ucx_start", *name));
}
} // namespace
// No slot is granted before this, and no every Open is accepted after it.
void Publisher::ucx_start()
{
    if(auto pub = p_ ? p_->instance() : nullptr)
    {
        check_parts_written(*p_);
        bool before = !pub->phase.was_started();
        if(pub->phase.start() && before)
            UCX_TRACE(Phase, pub->instance_id, 1);
        p_->poke();
    }
}
// The wait polls an exact count the progress thread keeps, and gives up at the deadline. A
// session may still fail between the count and the start: UcxFailedEvery reports it.
bool Publisher::ucx_start(std::uint32_t every, Deadline deadline)
{
    auto pub = p_ ? p_->instance() : nullptr;
    if(!pub)
        return false;
    check_parts_written(*p_);
    while(pub->phase.load() == transport::Phase::Before)
    {
        if(pub->holding.load(std::memory_order_acquire) >= every)
        {
            bool before = !pub->phase.was_started();
            if(!pub->phase.start()) // a finish won the race
                return false;
            if(before)
                UCX_TRACE(Phase, pub->instance_id, 1);
            p_->poke();
            return true;
        }
        if(std::chrono::steady_clock::now() >= deadline)
            return false;
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    return pub->phase.was_started();
}
void Publisher::finish(Outcome outcome)
{
    if(outcome != Outcome::End && outcome != Outcome::Cancelled && outcome != Outcome::Failed)
        throw std::invalid_argument("an instance ends with end, failed or cancelled");
    if(auto pub = p_ ? p_->instance() : nullptr)
    {
        if(pub->phase.finish(outcome))
            UCX_TRACE(Phase, pub->instance_id, 2);
        pub->wake_device();
        p_->poke();
    }
}
std::span<std::byte> Publisher::lent_ring() const
{
    // A finishing instance stays current while the next is made, and the loop may replace the
    // arena its ring is in meanwhile.
    auto pub = p_ ? p_->instance() : nullptr;
    if(!pub || !pub->limits.lend_source || pub->phase.load() >= transport::Phase::Finishing)
        return {};
    return {pub->source_base, std::size_t(pub->plan.source_bytes)};
}
void Publisher::write_part(std::string_view name, std::span<const std::byte> bytes)
{
    if(!p_)
        throw std::logic_error("moved publisher");
    if(!p_->instance())
        throw std::logic_error("no publisher instance: begin has not been called");
    p_->parts.write(name, bytes);
}
Health Publisher::health() const
{
    if(!p_)
        return {};
    auto pub = p_->instance();
    if(!pub)
        return {.quarantined_bytes = transport::quarantine().total.load(),
                .memory_hooks = p_->memory_hooks};
    auto observation = pub->health_copy.read();
    Health result{.frames = observation.frames,
                  .skipped = observation.skipped,
                  .failed_every = observation.failed_every,
                  .pressure = observation.pressure_from != 0,
                  .pressure_from = observation.pressure_from,
                  .slots_free = observation.slots_free,
                  .slots_held = observation.slots_held,
                  .quarantined_bytes = transport::quarantine().total.load(),
                  .memory_hooks = observation.memory_hooks,
                  .started = pub->phase.was_started(),
                  .topology = pub->topology_copy.read()};
    if(observation.source_failed)
        result.failure = "a GPU source event failed; its memory cannot be reused";
    for(const auto &row : std::span(observation.rows).first(observation.count))
    {
        if(!row.retiring)
            ++(wire::holds_device(row.delivery) ? result.every : result.latest);
        result.transfer_max_ns =
            std::max<std::uint64_t>(result.transfer_max_ns, row.transfer_max_ns);
        result.transfer_mean_ns =
            std::max<std::uint64_t>(result.transfer_mean_ns, row.transfer_mean_ns);
        if(row.transport.n && result.transport.find(row.transport.view()) == std::string::npos)
            result.transport +=
                (result.transport.empty() ? "" : ";") + std::string(row.transport.view());
    }
    return result;
}
Description Publisher::description() const
{
    if(!p_)
        throw std::logic_error("moved publisher");
    auto pub = p_->instance();
    if(!pub)
        throw std::logic_error("no publisher instance: begin has not been called");
    return pub->description;
}
} // namespace TangoUcx

namespace TangoUcx::transport
{
std::string handle(Publisher &publisher, std::string_view document)
{
    wire::Request request;
    auto status = wire::parse(document, request);
    if(status != wire::Ok || !publisher.p_)
        return wire::format(wire::Reply{status != wire::Ok ? status : wire::Finished});
    return wire::format(publisher.p_->control.call(request, std::chrono::steady_clock::now() +
                                                                std::chrono::seconds(3)));
}
namespace
{
std::shared_ptr<Pub> required_instance(const std::shared_ptr<Engine> &p)
{
    if(!p)
        throw std::logic_error("moved publisher");
    auto pub = p->instance();
    if(!pub)
        throw std::runtime_error("the publisher has no instance: none has begun, or the next "
                                 "is being made");
    return pub;
}
} // namespace
std::string ucx_stream(const Publisher &publisher)
{
    return wire::format(required_instance(publisher.p_)->stream_message());
}
// UcxSessions and UcxTopology are diagnostics, not the wire: their keys may change in any
// release, and no subscriber reads them. A label is any bytes, so they are dumped with what is
// not UTF-8 replaced.
namespace
{
using Json = nlohmann::ordered_json;
std::string dump(const Json &j)
{
    return j.dump(-1, ' ', false, Json::error_handler_t::replace);
}
} // namespace
// Written on the calling thread, from the loop's fixed Health copy.
std::string ucx_sessions(const Publisher &publisher)
{
    auto pub = required_instance(publisher.p_);
    auto observation = pub->health_copy.read();
    auto sessions = Json::array();
    for(const auto &row : std::span(observation.rows).first(observation.count))
        sessions.push_back(Json{{"ordinal", row.ordinal},
                                {"label", row.label.view()},
                                {"delivery", wire::delivery_name(row.delivery)},
                                {"state", row.retiring ? "retiring" : "ready"},
                                {"depth", row.depth},
                                {"room", row.room},
                                {"sent", row.sent},
                                {"skipped", row.skipped},
                                {"transfer_max_us", std::uint64_t(row.transfer_max_ns) / 1000},
                                {"transport", row.transport.view()},
                                {"passes", row.passes},
                                {"parts", row.parts}});
    return dump({{"instance_id", pub->instance_id},
                 {"missing", observation.missing},
                 {"sessions", std::move(sessions)}});
}
std::string ucx_topology(const Publisher &publisher)
{
    const auto topology = publisher.health().topology;
    auto devices = Json::array();
    for(const auto &device : topology.network_devices)
        devices.push_back(Json{{"name", device.name}, {"numa_node", device.numa_node}});
    return dump({{"cpu", topology.cpu},
                 {"numa_node", topology.numa_node},
                 {"ring_numa_node", topology.ring_numa_node},
                 {"allowed_cpus", topology.allowed_cpus},
                 {"sibling_cpus", topology.sibling_cpus},
                 {"network_devices", std::move(devices)}});
}
} // namespace TangoUcx::transport
