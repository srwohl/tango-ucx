// SPDX-FileCopyrightText: 2026 Copyright contributors to the tango-ucx project
// SPDX-License-Identifier: LGPL-3.0-or-later
#include "follow.h"

#include <sys/epoll.h>
#include <unistd.h>

#include <stdexcept>
#include <utility>
#include <vector>

namespace TangoUcx::transport
{
namespace
{
// UcxStream is read at a boundary: every 2 ms at first, doubling to 10 ms while the device idles.
constexpr std::chrono::milliseconds k_first_read{2}, k_idle_read{10};
// The longest wait for a joined session's Ready.
constexpr std::chrono::seconds k_join{5};

// The follow threads close did not wait for. Each finishes once its Tango call returns. They are
// joined here as they finish, and all at exit, before the Tango client is torn down: this list
// is made after it, on the first stop that leaves a thread behind.
class Stragglers
{
  public:
    static void keep(std::jthread thread, std::shared_ptr<Follow> follow)
    {
        static Stragglers stragglers;
        std::lock_guard l(stragglers.m);
        std::erase_if(stragglers.threads, [](auto &straggler) { return finished(straggler); });
        stragglers.threads.emplace_back(std::move(thread), std::move(follow));
    }

  private:
    using Straggler = std::pair<std::jthread, std::shared_ptr<Follow>>;
    static bool finished(Straggler &straggler)
    {
        {
            std::lock_guard l(straggler.second->m);
            if(!straggler.second->exited)
                return false;
        }
        straggler.first.join(); // it has returned, so this is at once
        return true;
    }
    std::mutex m;
    std::vector<Straggler> threads; // each joins as it is destroyed, at exit
};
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
    first.f_ = std::make_shared<Follow>(std::move(reopen), *first.s_);
    first.f_->start();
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
}
void Follow::start()
{
    if(delivery != Delivery::Every)
        return;
    thread = std::jthread(
        [self = shared_from_this()]
        {
            self->work();
            {
                std::lock_guard l(self->m);
                self->exited = true;
            }
            self->cv.notify_all();
        });
}
Follow::~Follow()
{
    stop();
    if(poll_fd >= 0)
        ::close(poll_fd);
}
void Follow::stop(Deadline d)
{
    std::optional<Subscription> closing;
    {
        std::unique_lock l(m);
        stopping = true;
        cv.notify_all();
        auto has_returned = [&] { return exited; };
        bool returned = !thread.joinable();
        if(!returned && no_deadline(d))
            cv.wait(l, has_returned), returned = true;
        else if(!returned)
            returned = cv.wait_until(l, d, has_returned);
        closing = std::move(ahead);
        ahead.reset();
        l.unlock();
        if(thread.joinable() && thread.get_id() == std::this_thread::get_id())
            thread.detach(); // the thread let go of the last hold on this Follow
        else if(returned && thread.joinable())
            thread.join();
        else if(thread.joinable())
            Stragglers::keep(std::move(thread), shared_from_this());
    }
    ready.clear();
    // closing closes the session joined ahead here, after the lock
}
void Follow::watch(Sub &s)
{
    {
        std::lock_guard l(m);
        ended = false;
        watched = &s;
    }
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
        std::shared_ptr<const PartsView> held;
        {
            std::unique_lock l(m);
            cv.wait(l, [&] { return stopping || (ended && !ahead); });
            if(stopping)
                return;
            // The watched session has ended: its End came after the newest of every part. Read
            // under the lock, since close frees the session only after it stopped this thread.
            held = watched->parts();
        }
        auto joined = join(Deadline::max(), std::move(held));
        if(!joined)
            return; // stopping
        watch(*joined->s_);
        {
            // Signalled under the lock, so a next that takes the session clears it after.
            std::lock_guard l(m);
            if(stopping)
                return; // joined after close: it closes here, on this thread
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
