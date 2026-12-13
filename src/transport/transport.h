// SPDX-FileCopyrightText: 2026 Copyright contributors to the tango-ucx project
// SPDX-License-Identifier: LGPL-3.0-or-later
#pragma once

#include <tango-ucx/testing.h>
#include <tango-ucx/ucx.h>

#include <functional>
#include <stdexcept>
#include <string>
#include <string_view>

namespace TangoUcx::transport
{
// Sends a Close document through the UCX command; true when the reply's status is ok.
using Closer = std::function<bool(std::string_view, Deadline)>;

struct Offer
{
    Description description;
    PublisherLimits limits;
    std::uint64_t instance_id = 0;
    std::uint64_t instance_number = 0; // 0: the publisher did not say
    std::uint64_t publisher_id = 0;
};

// A UCX command's JSON document in, its reply document out; parsed on the calling thread.
std::string handle(Publisher &, std::string_view document);
std::string ucx_stream(const Publisher &);
// The UcxSessions document: the sessions of the last Health sample.
std::string ucx_sessions(const Publisher &);
// The UcxTopology document: the publisher's last progress-thread topology sample.
std::string ucx_topology(const Publisher &);
// "tango-ucx/0 open" -> 0; -1 when the description is not a UCX command marker.
int marker_major(std::string_view type_description);
// Throws when the document is malformed or of another major version.
Offer parse_ucx_stream(std::string_view document);

class PendingSubscription
{
  public:
    PendingSubscription(PendingSubscription &&) noexcept;
    PendingSubscription &operator=(PendingSubscription &&) noexcept;
    PendingSubscription(const PendingSubscription &) = delete;
    PendingSubscription &operator=(const PendingSubscription &) = delete;
    ~PendingSubscription();
    std::string open_message() const;
    Subscription start(std::string_view open_reply, Deadline, Closer) &&;

  private:
    friend PendingSubscription prepare(const Offer &, SubscriptionOptions,
                                       std::shared_ptr<const PartsView>);
    struct Impl;
    explicit PendingSubscription(std::unique_ptr<Impl>);
    std::unique_ptr<Impl> p_;
};

// `carried`: the parts a following subscription holds from the publisher's earlier series.
PendingSubscription prepare(const Offer &, SubscriptionOptions = {},
                            std::shared_ptr<const PartsView> carried = nullptr);
// An Open the publisher refused. `later`: the series cannot take it, and a later one may.
// `again`: the same series may take it once a session or the loop is free.
struct Refused : std::runtime_error
{
    Refused(const std::string &what, bool later, bool again)
        : std::runtime_error(what), later(later), again(again)
    {
    }
    bool later, again;
};

// How a following subscription reaches the next series: UcxStream now, and the Open of the series
// a UcxStream document names, waiting for its Ready until the deadline, with the parts it holds.
struct Reopen
{
    std::function<std::string()> stream;
    std::function<Subscription(std::string_view stream, Deadline,
                               std::shared_ptr<const PartsView> held)>
        open;
};
// The subscription follows the device from its series on.
Subscription follow(Subscription, Reopen);

// The GPU runtime's interface lives in testing.h, where a test registers a fake.
using testing::Allocation;
using testing::GpuEvent;
using testing::GpuEventState;
using testing::GpuRuntime;
void register_gpu_runtime(GpuRuntime &);

} // namespace TangoUcx::transport
