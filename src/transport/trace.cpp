// SPDX-FileCopyrightText: 2026 Copyright contributors to the tango-ucx project
// SPDX-License-Identifier: LGPL-3.0-or-later
#include "trace.h"

#include <cstdlib>
#include <cstring>
#include <ctime>
#include <fcntl.h>
#include <new>
#include <sys/mman.h>
#include <sys/prctl.h>
#include <sys/stat.h>
#include <unistd.h>

namespace TangoUcx::transport::trace
{
namespace
{
constexpr std::uint64_t k_capacity = 1 << 16;

struct Ring
{
    Header *header = nullptr;
    Record *records = nullptr;
    std::string path;
};

Ring open_ring()
{
    const char *dir = std::getenv("TANGO_UCX_TRACE_DIR");
    if(!dir || !*dir)
        return {};
    auto file = std::string(dir) + "/tango-ucx-" + std::to_string(::getpid()) + ".trace";
    int fd = ::open(file.c_str(), O_RDWR | O_CREAT | O_TRUNC | O_CLOEXEC, 0644);
    if(fd < 0)
        return {};
    auto bytes = sizeof(Header) + k_capacity * sizeof(Record);
    void *memory = ::ftruncate(fd, off_t(bytes)) == 0
                       ? ::mmap(nullptr, bytes, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0)
                       : MAP_FAILED;
    ::close(fd);
    if(memory == MAP_FAILED)
        return {};
    auto *header = new(memory) Header{};
    header->magic = k_magic;
    header->version = k_version;
    header->record_bytes = sizeof(Record);
    header->capacity = k_capacity;
    header->pid = std::uint64_t(::getpid());
    ::prctl(PR_GET_NAME, header->process);
    auto *records = new(static_cast<std::byte *>(memory) + sizeof(Header)) Record[k_capacity]{};
    return {header, records, std::move(file)};
}

const Ring &ring()
{
    static const Ring r = open_ring();
    return r;
}

std::uint64_t monotonic_ns() noexcept
{
    timespec t{};
    ::clock_gettime(CLOCK_MONOTONIC, &t);
    return std::uint64_t(t.tv_sec) * 1'000'000'000ull + std::uint64_t(t.tv_nsec);
}
} // namespace

void emit(Event event, std::uint64_t key, std::uint64_t a, std::uint64_t b,
          std::uint32_t c) noexcept
{
    const auto &r = ring();
    if(!r.records)
        return;
    auto at = r.header->head.fetch_add(1, std::memory_order_relaxed);
    auto &record = r.records[at % k_capacity];
    record.stamp.store(0, std::memory_order_relaxed);
    std::atomic_thread_fence(std::memory_order_release);
    record.ns.store(monotonic_ns(), std::memory_order_relaxed);
    record.key.store(key, std::memory_order_relaxed);
    record.a.store(a, std::memory_order_relaxed);
    record.b.store(b, std::memory_order_relaxed);
    record.event.store(std::uint32_t(event), std::memory_order_relaxed);
    record.c.store(c, std::memory_order_relaxed);
    record.stamp.store(at + 1, std::memory_order_release);
}

std::string path()
{
    return ring().path;
}

std::vector<Entry> read(const std::string &file)
{
    std::vector<Entry> entries;
    int fd = ::open(file.c_str(), O_RDONLY | O_CLOEXEC);
    if(fd < 0)
        return entries;
    struct stat st{};
    void *memory = ::fstat(fd, &st) == 0 && std::uint64_t(st.st_size) >= sizeof(Header)
                       ? ::mmap(nullptr, std::size_t(st.st_size), PROT_READ, MAP_SHARED, fd, 0)
                       : MAP_FAILED;
    ::close(fd);
    if(memory == MAP_FAILED)
        return entries;
    const auto *header = static_cast<const Header *>(memory);
    const auto *records =
        reinterpret_cast<const Record *>(static_cast<const std::byte *>(memory) + sizeof(Header));
    if(header->magic == k_magic && header->version == k_version &&
       sizeof(Header) + header->capacity * sizeof(Record) <= std::uint64_t(st.st_size))
    {
        auto head = header->head.load(std::memory_order_acquire);
        for(auto at = head > header->capacity ? head - header->capacity : 0; at < head; ++at)
        {
            const auto &record = records[at % header->capacity];
            if(record.stamp.load(std::memory_order_acquire) != at + 1)
                continue;
            Entry e{record.ns.load(std::memory_order_relaxed),
                    record.key.load(std::memory_order_relaxed),
                    record.a.load(std::memory_order_relaxed),
                    record.b.load(std::memory_order_relaxed),
                    Event(record.event.load(std::memory_order_relaxed)),
                    record.c.load(std::memory_order_relaxed)};
            std::atomic_thread_fence(std::memory_order_acquire);
            if(record.stamp.load(std::memory_order_relaxed) == at + 1)
                entries.push_back(e);
        }
    }
    ::munmap(memory, std::size_t(st.st_size));
    return entries;
}
} // namespace TangoUcx::transport::trace
