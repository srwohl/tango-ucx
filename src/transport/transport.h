// SPDX-FileCopyrightText: 2026 Copyright contributors to the tango-ucx project
// SPDX-License-Identifier: LGPL-3.0-or-later
#pragma once

#include <tango-ucx/testing.h>
#include <tango-ucx/ucx.h>

#include <functional>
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
};

// A UCX command's JSON document in, its reply document out; parsed on the calling thread.
std::string handle(Publisher &, std::string_view document);
std::string ucx_stream(const Publisher &);
// The UcxSessions document: the sessions of the last Health sample.
std::string ucx_sessions(const Publisher &);
// The UcxEnded document: the latest instance to end for its followers.
std::string ucx_ended(const Publisher &);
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
    friend PendingSubscription prepare(const Offer &, bool, SubscriptionOptions, std::uint32_t);
    struct Impl;
    explicit PendingSubscription(std::unique_ptr<Impl>);
    std::unique_ptr<Impl> p_;
};

// A range of frames makes it a puller: whole batches, and no more than its ring's depth.
PendingSubscription prepare(const Offer &, bool every, SubscriptionOptions = {},
                            std::uint32_t range = 0);

// The GPU runtime's interface lives in testing.h, where a test registers a fake.
using testing::Allocation;
using testing::GpuEvent;
using testing::GpuEventState;
using testing::GpuRuntime;
void register_gpu_runtime(GpuRuntime &);

} // namespace TangoUcx::transport
