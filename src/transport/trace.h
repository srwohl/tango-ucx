// SPDX-FileCopyrightText: 2026 Copyright contributors to the tango-ucx project
// SPDX-License-Identifier: LGPL-3.0-or-later
#pragma once
//
// An event trace for watching a stream, built only with -DTANGO_UCX_TRACE=ON. Without it,
// UCX_TRACE expands to nothing and its arguments are not evaluated.
//
// With it, a process records only when TANGO_UCX_TRACE_DIR is set. It then writes a ring of
// fixed-size records to <dir>/tango-ucx-<pid>.trace, which another process may map and read.
// A writer never waits and never learns whether anyone reads. A reader that falls behind by
// more than the ring loses the oldest records.
//
// The file is a Header followed by `capacity` Records. A record is complete when its stamp is
// its position plus one. tools/trace.py reads it and takes the event names from this file.

#include <atomic>
#include <cstdint>
#include <string>
#include <vector>

namespace TangoUcx::transport::trace
{
// The arguments are key, a, b, c. Delivery is the wire value: 0 latest, 1 every, 2 pull.
enum class Event : std::uint32_t
{
    InstanceBegin = 1, // instance; source base; source bytes; slot count
    Phase = 2,         // instance; 1 started, 2 finishing, 3 ended
    ArenaAllocated = 3, // arena base; bytes
    ArenaFaulted = 4,   // arena base; bytes
    ArenaKept = 5,      // arena base; the instance that keeps it
    ArenaReleased = 6,  // arena base; bytes
    Quarantined = 7,    // instance
    Grant = 10,         // instance; -; -; slot
    Acquire = 11,       // instance; -; -; slot
    Publish = 12,       // instance; payload bytes; -; slot
    Cancel = 13,        // instance; -; -; slot
    Route = 14,         // instance; frame index; recipients; slot
    RouteCancelled = 15, // instance; -; -; slot
    Pressure = 16,      // instance; the session the device waits for, or 0 when it waits for none
    Ungrant = 17,       // instance; -; -; slot. A grant the device had not taken, taken back
    Open = 20,          // session; instance; ring depth; delivery
    Label = 21,         // session; label bytes 0 to 7; label bytes 8 to 15. From either side
    Send = 22,          // session; frame index; sequence; slot
    SendDone = 23,      // session; UCX status; -; slot
    Skip = 24,          // session; frame index
    CreditIn = 25,      // session; credit
    Retire = 26,        // session; RetireCause
    EndOut = 27,        // session; sequences
    SubOpen = 30,       // session; ring depth; batch size; delivery
    Arrive = 31,        // session; sequence; frame index; receive slot
    Landed = 32,        // session; -; -; receive slot
    Batch = 33,         // session; first sequence; frames; first receive slot
    Read = 34,          // session; -; -; first receive slot
    Release = 35,       // session; first sequence; frames; first receive slot
    CreditOut = 36,     // session; credit
    EndIn = 37,         // session; sequences
};

inline constexpr std::uint64_t k_magic = 0x3143525458435554ull; // "TUCXTRC1"
inline constexpr std::uint32_t k_version = 1;

struct Header
{
    std::uint64_t magic;
    std::uint32_t version, record_bytes;
    std::uint64_t capacity, pid;
    std::atomic<std::uint64_t> head; // records written, including those overwritten
    char process[24];                // the process name, as the kernel knows it
};
static_assert(sizeof(Header) == 64);

struct Record
{
    std::atomic<std::uint64_t> stamp, ns, key, a, b; // ns is CLOCK_MONOTONIC
    std::atomic<std::uint32_t> event, c;
};
static_assert(sizeof(Record) == 48);

// One complete record, as read back.
struct Entry
{
    std::uint64_t ns, key, a, b;
    Event event;
    std::uint32_t c;
};

#ifdef TANGO_UCX_TRACE
void emit(Event, std::uint64_t key, std::uint64_t a = 0, std::uint64_t b = 0,
          std::uint32_t c = 0) noexcept;
// This process's trace file, or empty when it does not trace.
std::string path();
// The complete records still in a trace file, oldest first.
std::vector<Entry> read(const std::string &path);
#define UCX_TRACE(event, ...)                                                                      \
    ::TangoUcx::transport::trace::emit(::TangoUcx::transport::trace::Event::event, __VA_ARGS__)
#else
#define UCX_TRACE(event, ...) ((void)0)
#endif
} // namespace TangoUcx::transport::trace
