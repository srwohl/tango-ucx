// SPDX-FileCopyrightText: 2026 Copyright contributors to the tango-ucx project
// SPDX-License-Identifier: LGPL-3.0-or-later
#pragma once

// What tests and benchmarks need beyond the public API, to subscribe in-process
// without Tango and to inject GPU faults. It is outside the compatibility promise.

#include <tango-ucx/ucx.h>

#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>
#include <string_view>

namespace TangoUcx::testing
{
enum class Close
{
    Fenced,
    Lost // the Close never reaches the publisher
};
// An in-process subscription, with no Tango, following the publisher's series with `follow`.
// Fenced or following: the publisher must outlive the subscription.
Subscription subscribe(Publisher &, SubscriptionOptions = {}, Close = Close::Fenced);
std::string command(Publisher &, std::string_view json); // a UCX command, as literal JSON
std::string ucx_stream(const Publisher &);
std::string ucx_sessions(const Publisher &); // the diagnostic, whose keys may change

// A subscription opened from another process: the child prepares, the parent answers.
class Pending
{
  public:
    Pending(Pending &&) noexcept;
    Pending &operator=(Pending &&) noexcept;
    Pending(const Pending &) = delete;
    Pending &operator=(const Pending &) = delete;
    ~Pending();
    std::string open_message() const;
    Subscription start(std::string_view reply, Deadline) &&;

  private:
    friend Pending prepare(std::string_view, SubscriptionOptions);
    struct Impl;
    explicit Pending(std::unique_ptr<Impl>);
    std::unique_ptr<Impl> p_;
};
Pending prepare(std::string_view ucx_stream, SubscriptionOptions = {});

// What the transport needs of a GPU; tango-ucx-cuda implements it and registers itself. A test
// registers its own to inject faults.
enum class GpuEventState
{
    Pending,
    Done,
    Failed
};
struct GpuEvent
{
    void *handle = nullptr;
};
struct Allocation
{
    void *base = nullptr;
    std::size_t bytes = 0;
    int gpu = -1;
    bool pinned = false;
};
struct GpuRuntime
{
    virtual Allocation allocate(int gpu, std::size_t bytes) = 0;
    virtual Allocation allocate_pinned(int gpu, std::size_t bytes) = 0;
    virtual void release(Allocation) = 0;
    virtual GpuEvent make_event(int gpu) = 0;
    virtual void destroy_event(GpuEvent) = 0;
    // Never throws: a failed record shows as Failed at query.
    virtual void record(GpuEvent, GpuStream) = 0;
    virtual GpuEventState query(GpuEvent) = 0;
    virtual void copy_to_host(void *to, const void *from, std::size_t bytes) = 0;
    virtual ~GpuRuntime() = default;
};
// Returns the runtime it replaces, null when there was none, so a fake can wrap and restore it.
GpuRuntime *register_gpu_runtime(GpuRuntime &);
} // namespace TangoUcx::testing
