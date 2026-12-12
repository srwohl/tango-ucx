// SPDX-FileCopyrightText: 2026 Copyright contributors to the tango-ucx project
// SPDX-License-Identifier: LGPL-3.0-or-later
#include "join.h"

#include <tango-ucx/tango.h>
#include <transport.h>

#include <tango/tango.h>

#include <condition_variable>
#include <deque>
#include <mutex>
#include <pthread.h>
#include <stdexcept>
#include <thread>
#include <utility>

namespace TangoUcx
{
namespace detail
{
// What a Follower and its runs share. Its thread reads UcxStream and sends each Open, so a
// consumer busy with one run does not hold up the next instance's start fence.
struct Followed : std::enable_shared_from_this<Followed>
{
    Followed(Tango::DeviceProxy &device, FollowerOptions o) : options(std::move(o)), proxy(device)
    {
    }

    // An instance seen in UcxStream, to join; or one the instance numbers skipped, to report.
    struct Pending
    {
        std::string document;
        std::uint64_t id = 0, number = 0;
        bool initial = false; // active when the follower was made
        std::string missed;
    };

    // Reads UcxStream and queues the instance it names, if new, after any the numbers skipped.
    // A device with no instance raises, and one not up yet does not answer: neither names one.
    // `initial` is the follower's first look. The follower's thread, or its maker before it.
    void look(bool initial)
    {
        std::string document;
        transport::Offer offer;
        try
        {
            proxy.read_attribute("UcxStream") >> document;
            offer = transport::parse_ucx_stream(document);
        }
        catch(const Tango::DevFailed &)
        {
            return;
        }
        catch(const std::exception &)
        {
            return;
        }
        if(offer.instance_id == last_id)
            return;
        std::lock_guard lock(m);
        // A number lower than the last is a restarted device, which counts from 1 again.
        if(last_number && offer.instance_number > last_number + 1)
            for(auto n = last_number + 1; n < offer.instance_number; ++n)
                pending.push_back(
                    {{}, 0, n, false, "it began and ended between two reads of UcxStream"});
        last_id = offer.instance_id;
        last_number = offer.instance_number;
        pending.push_back(
            {std::move(document), offer.instance_id, offer.instance_number, initial, {}});
        cv.notify_all();
    }
    // Whether the next pending instance can be handed on: a skipped one at once, one to join
    // when a run's place is free. Under m.
    bool can_take() const
    {
        return !pending.empty() && (!pending.front().missed.empty() || joined < options.runs);
    }
    void work()
    {
        pthread_setname_np(pthread_self(), "tango-ucx-follow");
        auto next_look = std::chrono::steady_clock::now();
        for(;;)
        {
            if(std::chrono::steady_clock::now() >= next_look)
            {
                look(false);
                next_look = std::chrono::steady_clock::now() + options.poll;
            }
            Pending next;
            {
                std::unique_lock lock(m);
                cv.wait_until(lock, next_look, [&] { return stopping || can_take(); });
                if(stopping)
                    return;
                if(!can_take())
                    continue;
                next = std::move(pending.front());
                pending.pop_front();
                if(!next.missed.empty())
                {
                    ready.push_back(
                        Run(shared_from_this(), next.id, next.number, {}, std::move(next.missed)));
                    cv.notify_all();
                    continue;
                }
                ++joined; // the place is taken before the Open, and given back if it fails
            }
            std::optional<Subscription> subscription;
            std::string why;
            try
            {
                subscription.emplace(join(proxy, next.document,
                                          std::chrono::steady_clock::now() + options.join,
                                          options));
            }
            catch(const Tango::DevFailed &e)
            {
                why = e.errors.length() ? e.errors[0].desc.in() : "the Open failed";
            }
            catch(const std::exception &e)
            {
                why = e.what();
            }
            std::lock_guard lock(m);
            if(!subscription)
            {
                --joined;
                if(next.initial) // began before anyone followed: not a missed run
                {
                    cv.notify_all();
                    continue;
                }
            }
            ready.push_back(Run(shared_from_this(), next.id, next.number, std::move(subscription),
                                std::move(why)));
            cv.notify_all();
        }
    }

    const FollowerOptions options;
    Tango::DeviceProxy proxy;      // the follower's thread's, or its maker's before it starts
    std::uint64_t last_id = 0;     // the follower's thread's: the last instance seen
    std::uint64_t last_number = 0; // and its number

    std::mutex m;
    std::condition_variable cv;
    bool stopping = false;
    std::deque<Pending> pending;
    std::deque<Run> ready;
    std::size_t joined = 0; // joined runs not yet destroyed
    std::thread thread;
};
} // namespace detail

Run::Run(std::shared_ptr<detail::Followed> f, std::uint64_t id, std::uint64_t number,
         std::optional<Subscription> subscription, std::string missed)
    : f_(std::move(f)), id_(id), number_(number), subscription_(std::move(subscription)),
      missed_(std::move(missed))
{
}
Run::Run(Run &&o) noexcept
    : f_(std::move(o.f_)), id_(o.id_), number_(o.number_),
      subscription_(std::move(o.subscription_)), missed_(std::move(o.missed_))
{
    o.subscription_.reset();
}
Run &Run::operator=(Run &&o) noexcept
{
    if(this != &o)
    {
        Run gone(std::move(*this));
        f_ = std::move(o.f_);
        id_ = o.id_;
        number_ = o.number_;
        subscription_ = std::move(o.subscription_);
        o.subscription_.reset();
        missed_ = std::move(o.missed_);
    }
    return *this;
}
// The session closes first: its ring is given back before the follower may join the next.
Run::~Run()
{
    if(!subscription_)
        return;
    subscription_.reset();
    if(f_)
    {
        std::lock_guard lock(f_->m);
        --f_->joined;
        f_->cv.notify_all();
    }
}
std::uint64_t Run::instance_id() const
{
    return id_;
}
std::uint64_t Run::instance_number() const
{
    return number_;
}
Subscription *Run::subscription()
{
    return subscription_ ? &*subscription_ : nullptr;
}
const std::string &Run::missed() const
{
    return missed_;
}

namespace
{
// Stops the follower's thread and closes the runs not handed out.
void stop(detail::Followed &f)
{
    {
        std::lock_guard lock(f.m);
        f.stopping = true;
    }
    f.cv.notify_all();
    if(f.thread.joinable())
        f.thread.join();
    std::deque<Run> left; // destroyed outside the lock: a run takes it to give back its place
    {
        std::lock_guard lock(f.m);
        left.swap(f.ready);
    }
}
} // namespace

Follower::Follower(Tango::DeviceProxy &proxy, FollowerOptions options)
{
    if(!options.runs)
        throw std::invalid_argument("a follower holds at least one run");
    if((options.subscription.delivery == Delivery::Pull) != (options.subscription.range > 0))
        throw std::invalid_argument("a puller takes a range of at least one frame, and no other "
                                    "delivery takes a range");
    if(options.poll <= std::chrono::milliseconds::zero())
        throw std::invalid_argument(
            "a follower reads UcxStream at intervals of at least a millisecond");
    f_ = std::make_shared<detail::Followed>(proxy, std::move(options));
    f_->look(true); // the instance active as the follower is made
    f_->thread = std::thread([f = f_.get()] { f->work(); });
}
Follower::Follower(Follower &&) noexcept = default;
Follower &Follower::operator=(Follower &&o) noexcept
{
    if(this != &o)
    {
        Follower gone(std::move(*this));
        f_ = std::move(o.f_);
    }
    return *this;
}
Follower::~Follower()
{
    if(f_)
        stop(*f_);
}
std::optional<Run> Follower::next(Deadline deadline)
{
    if(!f_)
        throw std::logic_error("moved follower");
    std::unique_lock lock(f_->m);
    if(!f_->cv.wait_until(lock, deadline, [&] { return !f_->ready.empty(); }))
        return std::nullopt;
    auto run = std::move(f_->ready.front());
    f_->ready.pop_front();
    return run;
}
} // namespace TangoUcx
