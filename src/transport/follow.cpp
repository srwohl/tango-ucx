// SPDX-FileCopyrightText: 2026 Copyright contributors to the tango-ucx project
// SPDX-License-Identifier: LGPL-3.0-or-later
#include "follow.h"

#include <sys/epoll.h>
#include <unistd.h>

#include <stdexcept>

namespace TangoUcx::transport
{
namespace
{
// UcxStream is read at a boundary: every 2 ms at first, doubling to 10 ms while the device idles.
constexpr std::chrono::milliseconds k_first_read{2}, k_idle_read{10};
// The longest wait for a joined session's Ready.
constexpr std::chrono::seconds k_join{5};

void add(int poll_fd, int fd)
{
    epoll_event event{};
    event.events = EPOLLIN;
    event.data.fd = fd;
    if(::epoll_ctl(poll_fd, EPOLL_CTL_ADD, fd, &event) != 0)
        throw std::runtime_error("cannot poll a subscription's queue");
}
} // namespace

Subscription follow(Subscription first, Reopen reopen)
{
    if(!first.s_)
        throw std::logic_error("moved subscription");
    first.f_ = std::make_unique<Follow>(std::move(reopen), *first.s_);
    return first;
}
void session_ended(Follow &f)
{
    {
        std::lock_guard l(f.m);
        f.ended = true;
    }
    f.cv.notify_all();
}

Follow::Follow(Reopen r, Sub &first)
    : reopen(std::move(r)), delivery(first.options.delivery), seen_id(first.offer.instance_id)
{
    watch(first);
    if(delivery == Delivery::Every)
        thread = std::jthread([this] { work(); });
}
Follow::~Follow()
{
    stop();
    if(poll_fd >= 0)
        ::close(poll_fd);
}
void Follow::stop()
{
    {
        std::lock_guard l(m);
        stopping = true;
    }
    cv.notify_all();
    if(thread.joinable())
        thread.join();
    ahead.reset(); // closes it
    ready.clear();
}
void Follow::watch(Sub &s)
{
    {
        std::lock_guard l(m);
        ended = false;
    }
    watched = &s;
    s.follower.store(this);
    if(s.outcome.load())
        session_ended(*this);
}
std::optional<Subscription> Follow::join(Deadline d, std::shared_ptr<const PartsView> held)
{
    for(auto wait = k_first_read;; wait = std::min(wait * 2, k_idle_read))
    {
        try
        {
            auto document = reopen.stream();
            auto offer = parse_ucx_stream(document);
            if(offer.instance_id != seen_id)
                try
                {
                    auto joined = reopen.open(
                        document, std::min(d, std::chrono::steady_clock::now() + k_join), held);
                    seen_id = offer.instance_id;
                    return joined;
                }
                catch(const Refused &refused)
                {
                    // A full table or a busy publisher may take it at the next read. Any other
                    // refusal misses the series.
                    if(!refused.again)
                        seen_id = offer.instance_id;
                }
                catch(...) // its Open failed: the series is missed
                {
                    seen_id = offer.instance_id;
                }
        }
        catch(...) // the device is not up yet
        {
        }
        std::unique_lock l(m);
        auto until = std::min(d, std::chrono::steady_clock::now() + wait);
        if(cv.wait_until(l, until, [&] { return stopping; }) ||
           std::chrono::steady_clock::now() >= d)
            return {};
    }
}
// Joins the next series once the session it watches has ended and none waits ahead.
void Follow::work()
{
    for(;;)
    {
        {
            std::unique_lock l(m);
            cv.wait(l, [&] { return stopping || (ended && !ahead); });
            if(stopping)
                return;
        }
        // The watched session has ended: its End came after the newest of every part.
        auto joined = join(Deadline::max(), watched->parts());
        if(!joined)
            return; // stopping
        watch(*joined->s_);
        {
            // Signalled under the lock, so a next that takes the session clears it after.
            std::lock_guard l(m);
            ahead = std::move(joined);
            ready.signal();
        }
        cv.notify_all(); // a next that waits
    }
}
int Follow::fd(Sub &current)
{
    std::lock_guard l(m);
    if(poll_fd < 0)
    {
        poll_fd = ::epoll_create1(EPOLL_CLOEXEC);
        if(poll_fd < 0)
            throw std::runtime_error("cannot make a subscription's fd");
        add(poll_fd, ready.fd());
        add(poll_fd, polled_queue = current.queue.watch());
    }
    return poll_fd;
}
void Follow::moved_to(Sub &current)
{
    std::lock_guard l(m);
    if(poll_fd < 0)
        return;
    ::epoll_ctl(poll_fd, EPOLL_CTL_DEL, polled_queue, nullptr);
    add(poll_fd, polled_queue = current.queue.watch());
}
} // namespace TangoUcx::transport
