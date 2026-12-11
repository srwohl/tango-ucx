// SPDX-FileCopyrightText: 2026 Copyright contributors to the tango-ucx project
// SPDX-License-Identifier: LGPL-3.0-or-later
#include <tango-ucx/testing.h>

#include "memory.h"
#include "transport.h"
#include "wire.h"

#include <chrono>
#include <stdexcept>

namespace TangoUcx::testing
{
namespace
{
transport::PendingSubscription pending_of(std::string_view stream, Delivery delivery,
                                          SubscriptionOptions options, std::uint32_t range)
{
    if((delivery == Delivery::Pull) != (range > 0))
        throw std::invalid_argument("a puller takes a range of at least one frame; no other does");
    return transport::prepare(transport::parse_ucx_stream(stream), delivery == Delivery::Every,
                              std::move(options), range);
}
} // namespace

struct Pending::Impl
{
    transport::PendingSubscription pending;
};
Pending::Pending(std::unique_ptr<Impl> p) : p_(std::move(p)) {}
Pending::Pending(Pending &&) noexcept = default;
Pending &Pending::operator=(Pending &&) noexcept = default;
Pending::~Pending() = default;
std::string Pending::open_message() const
{
    return p_->pending.open_message();
}
Subscription Pending::start(std::string_view reply, Deadline d) &&
{
    auto p = std::move(p_);
    return std::move(p->pending).start(reply, d, {});
}
Pending prepare(std::string_view stream, Delivery delivery, SubscriptionOptions options,
                std::uint32_t range)
{
    return Pending(
        std::make_unique<Pending::Impl>(pending_of(stream, delivery, std::move(options), range)));
}

Subscription subscribe(Publisher &publisher, Delivery delivery, SubscriptionOptions options,
                       std::uint32_t range, Close close)
{
    auto pending =
        pending_of(transport::ucx_stream(publisher), delivery, std::move(options), range);
    auto reply = transport::handle(publisher, pending.open_message());
    transport::Closer closer;
    if(close == Close::Fenced)
        closer = [&publisher](std::string_view document, Deadline)
        {
            wire::Reply r;
            return wire::parse(transport::handle(publisher, document), r) && r.status == wire::Ok;
        };
    return std::move(pending).start(
        reply, std::chrono::steady_clock::now() + std::chrono::seconds(5), std::move(closer));
}
std::string command(Publisher &publisher, std::string_view json)
{
    return transport::handle(publisher, json);
}
std::string ucx_stream(const Publisher &publisher)
{
    return transport::ucx_stream(publisher);
}
GpuRuntime *register_gpu_runtime(GpuRuntime &runtime)
{
    auto *earlier = transport::gpu_runtime();
    transport::register_gpu_runtime(runtime);
    return earlier;
}
} // namespace TangoUcx::testing
