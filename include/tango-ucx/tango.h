// SPDX-FileCopyrightText: 2026 Copyright contributors to the tango-ucx project
// SPDX-License-Identifier: LGPL-3.0-or-later
#pragma once

#include <tango-ucx/ucx.h>

#include <chrono>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace Tango
{
class Attr;
class Command;
class DeviceImpl;
class DeviceProxy;
} // namespace Tango

namespace TangoUcx
{
// <prefix>Open and <prefix>Close; subscribers find them by the markers in their type descriptions.
void install_ucx_commands(std::vector<Tango::Command *> &, std::string_view prefix = "Ucx");
// UcxStream and UcxEnded among them, which push change events as each instance begins and ends.
void install_ucx_attributes(std::vector<Tango::Attr *> &);
// Also pushes the publisher's Begun and Ended, from a thread of its own, as change events.
void attach_publisher(Tango::DeviceImpl &, Publisher &);
// Returns once no UCX command or attribute read is inside the publisher, and no event is pushed.
void detach_publisher(Tango::DeviceImpl &);
// Finds the UCX commands, reads UcxStream, opens a session and waits for the publisher's Ready.
Subscription every(Tango::DeviceProxy &, SubscriptionOptions = {});
Subscription latest(Tango::DeviceProxy &, SubscriptionOptions = {});
// A puller of the device's set: it takes `range` frames at each of its turns. A range is whole
// batches, no more than the receive ring holds, and the same for every puller of the set.
Subscription pull(Tango::DeviceProxy &, std::uint32_t range, SubscriptionOptions = {});

// How a Follower joins each instance.
struct FollowerOptions
{
    enum class Delivery : std::uint8_t
    {
        Every,
        Latest,
        Pull
    };
    Delivery delivery = Delivery::Every;
    std::uint32_t range =
        0; // a puller's frames at each of its turns: Pull only, and then at least 1
    SubscriptionOptions subscription;
    std::chrono::milliseconds join{5000}; // the wait for the publisher's Ready
    // Joined runs held at once, handed out or waiting for next(): each has its own receive ring,
    // of up to subscription.budget. At the bound the follower joins the next instance only once a
    // run is destroyed, and meanwhile a start fence that counts it holds the device.
    std::size_t runs = 2;
    // How often the follower reads UcxStream. A new instance is noticed at most this long after
    // it begins, and meanwhile a start fence that counts the follower holds the device.
    std::chrono::milliseconds poll{10};
};
namespace detail
{
struct Followed;
}
// One instance of a followed device, from a Follower: joined, or missed. A joined run's session
// tells how the instance ended: its outcome is End only when it received every frame and the
// device finished the instance after its last.
class Run
{
  public:
    Run(Run &&) noexcept;
    Run &operator=(Run &&) noexcept;
    Run(const Run &) = delete;
    Run &operator=(const Run &) = delete;
    ~Run();
    std::uint64_t instance_id() const;     // 0 for an instance the follower never saw
    std::uint64_t instance_number() const; // 0 when the publisher did not say
    // The run's session; nullptr when the run was missed.
    Subscription *subscription();
    // Why the follower did not join the instance; empty when it did.
    const std::string &missed() const;

  private:
    friend struct detail::Followed;
    Run(std::shared_ptr<detail::Followed>, std::uint64_t id, std::uint64_t number,
        std::optional<Subscription>, std::string missed);
    std::shared_ptr<detail::Followed> f_;
    std::uint64_t id_ = 0, number_ = 0;
    std::optional<Subscription> subscription_;
    std::string missed_;
};
// Follows a device across its publisher instances: a thread of its own reads UcxStream every
// `poll` and joins each new instance, so a consumer still busy with one run does not hold up the
// next. It asks the device and subscribes to no Tango event: a device server that is not up yet
// is a read that fails until it answers. Only the instance active when the follower is made is
// skipped if it cannot be joined: it began before anyone followed.
class Follower
{
  public:
    explicit Follower(Tango::DeviceProxy &, FollowerOptions = {});
    Follower(Follower &&) noexcept;
    Follower &operator=(Follower &&) noexcept;
    Follower(const Follower &) = delete;
    Follower &operator=(const Follower &) = delete;
    // Closes the runs not handed out. It may wait for a read or a join under way.
    ~Follower();
    // The next run, in the order the instances began; nullopt at the deadline. A run is missed
    // when its Open is refused or fails, or when the instance numbers skip one that began and
    // ended between two reads, such as while the device server was unreachable.
    std::optional<Run> next(Deadline);

  private:
    std::shared_ptr<detail::Followed> f_;
};
} // namespace TangoUcx
