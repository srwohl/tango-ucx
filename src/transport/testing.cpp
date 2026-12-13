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
transport::PendingSubscription pending_of(std::string_view stream, SubscriptionOptions options)
{
    return transport::prepare(transport::parse_ucx_stream(stream), std::move(options));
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
Pending prepare(std::string_view stream, SubscriptionOptions options)
{
    return Pending(std::make_unique<Pending::Impl>(pending_of(stream, std::move(options))));
}

namespace
{
Subscription open(Publisher &publisher, std::string_view stream, SubscriptionOptions options,
                  Close close, Deadline d, std::shared_ptr<const transport::PartsView> held = {})
{
    auto pending = transport::prepare(transport::parse_ucx_stream(stream), std::move(options),
                                      std::move(held));
    auto reply = transport::handle(publisher, pending.open_message());
    transport::Closer closer;
    if(close == Close::Fenced)
        closer = [&publisher](std::string_view document, Deadline)
        {
            wire::Reply r;
            return wire::parse(transport::handle(publisher, document), r) && r.status == wire::Ok;
        };
    return std::move(pending).start(reply, d, std::move(closer));
}
} // namespace

Subscription subscribe(Publisher &publisher, SubscriptionOptions options, Close close)
{
    auto first = open(publisher, transport::ucx_stream(publisher), options, close,
                      std::chrono::steady_clock::now() + std::chrono::seconds(5));
    if(!options.follow)
        return first;
    transport::Reopen reopen{
        [&publisher] { return transport::ucx_stream(publisher); },
        [&publisher, options, close](std::string_view stream, Deadline d,
                                     std::shared_ptr<const transport::PartsView> held)
        { return open(publisher, stream, options, close, d, std::move(held)); }};
    return transport::follow(std::move(first), std::move(reopen));
}
std::string command(Publisher &publisher, std::string_view json)
{
    return transport::handle(publisher, json);
}
std::string ucx_stream(const Publisher &publisher)
{
    return transport::ucx_stream(publisher);
}
std::string ucx_sessions(const Publisher &publisher)
{
    return transport::ucx_sessions(publisher);
}
GpuRuntime *register_gpu_runtime(GpuRuntime &runtime)
{
    auto *earlier = transport::gpu_runtime();
    transport::register_gpu_runtime(runtime);
    return earlier;
}
} // namespace TangoUcx::testing
