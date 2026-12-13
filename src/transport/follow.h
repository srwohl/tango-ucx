// SPDX-FileCopyrightText: 2026 Copyright contributors to the tango-ucx project
// SPDX-License-Identifier: LGPL-3.0-or-later
#pragma once

#include "tables.h"
#include "transport.h"

#include <condition_variable>
#include <mutex>
#include <optional>
#include <thread>

namespace TangoUcx::transport
{
// What a following subscription keeps beside its current session: the way to the next series,
// and for every the session joined ahead and the thread that joins it. The thread reads UcxStream
// only once the session it watches has ended, the current or the one ahead.
struct Follow
{
    Reopen reopen;
    Delivery delivery;
    // The last series opened or missed: UcxStream naming another is the next. Instance numbers
    // start again from 1 with each publisher, so the instance ID tells.
    std::uint64_t seen_id = 0;
    std::mutex m;
    std::condition_variable cv;
    bool stopping = false, ended = false; // ended: the watched session's End or failure came
    std::optional<Subscription> ahead;    // every: joined, waiting for next
    EventFd ready;                        // readable while a session joined ahead waits
    int poll_fd = -1, polled_queue = -1;  // the subscription's fd, made on the first fd()
    std::jthread thread;                  // every only: joins ahead
    Sub *watched = nullptr;               // the session watch was last given
    // `ended` waits for the watched session: every the current until it joins ahead, then that one.

    Follow(Reopen, Sub &first);
    Follow(const Follow &) = delete;
    Follow &operator=(const Follow &) = delete;
    ~Follow();
    // No session is joined from here on, and the one ahead is closed.
    void stop();
    // Reads UcxStream until a newer series is there and opens it: the session, or nothing at
    // the deadline or once stopped. A series whose Open fails, or is refused for good, is missed;
    // one refused for now, at a full table or a busy publisher, is tried again.
    // It holds the parts of `held`, which the next series does not send again.
    std::optional<Subscription> join(Deadline, std::shared_ptr<const PartsView> held);
    // The session whose End or failure starts the next read, and whose parts the next holds.
    void watch(Sub &);
    // The subscription's fd: an epoll of the current session's queue and `ready`.
    int fd(Sub &current);
    // After next: the fd follows the new current session.
    void moved_to(Sub &current);

  private:
    void work();
};
} // namespace TangoUcx::transport
