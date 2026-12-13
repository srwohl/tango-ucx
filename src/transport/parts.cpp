// SPDX-FileCopyrightText: 2026 Copyright contributors to the tango-ucx project
// SPDX-License-Identifier: LGPL-3.0-or-later
// The publisher's retained parts (PartStore): the revisions a device writes, kept until no frame
// still to be routed names them.
#include "publisher.h"

#include <algorithm>
#include <format>
#include <stdexcept>

namespace TangoUcx::transport
{
namespace
{
bool same_declaration(const PartDescription &a, const PartDescription &b)
{
    return a.name == b.name && a.element == b.element && a.shape == b.shape &&
           a.max_bytes == b.max_bytes;
}
} // namespace

const PartRevision *PartStore::named(std::size_t part, std::uint64_t named) const
{
    const auto &revisions = parts[part].revisions;
    auto after = std::ranges::upper_bound(revisions, named, {}, &PartRevision::number);
    return after == revisions.begin() ? nullptr : &*std::prev(after);
}
// A frame still to be routed names a revision at least as high as the oldest pending, so of
// each part only the revisions from the one that names it on are kept.
void PartStore::prune()
{
    auto oldest = pending.empty() ? revision : pending.front().first;
    for(std::size_t part = 0; part < parts.size(); ++part)
        if(const auto *kept = named(part, oldest))
        {
            auto &revisions = parts[part].revisions;
            revisions.erase(revisions.begin(), revisions.begin() + (kept - revisions.data()));
        }
}
void PartStore::declare(const std::vector<PartDescription> &declared)
{
    std::lock_guard lock(m);
    std::vector<Stored> next;
    for(const auto &part : declared)
    {
        auto kept = std::ranges::find_if(parts, [&](const Stored &stored)
                                         { return same_declaration(stored.declared, part); });
        next.push_back(kept == parts.end() ? Stored{part, part_bytes(part), {}} : std::move(*kept));
    }
    parts = std::move(next);
}
std::uint64_t PartStore::floor() const
{
    std::lock_guard lock(m);
    return pending.empty() ? revision : pending.front().first;
}
std::uint64_t PartStore::publish()
{
    std::lock_guard lock(m);
    if(!pending.empty() && pending.back().first == revision)
        ++pending.back().second;
    else
        pending.emplace_back(revision, 1);
    return revision;
}
void PartStore::routed(std::uint64_t named)
{
    std::lock_guard lock(m);
    auto entry = std::ranges::find(pending, named, &decltype(pending)::value_type::first);
    if(entry == pending.end())
        return;
    if(--entry->second == 0)
        pending.erase(entry);
    prune();
}
// The bytes are copied before the lock: a part may be large, and the loop routes under it.
void PartStore::write(std::string_view name, std::span<const std::byte> bytes)
{
    auto copy = std::make_shared<const std::vector<std::byte>>(bytes.begin(), bytes.end());
    std::lock_guard lock(m);
    auto part = std::ranges::find(parts, name, [](const Stored &stored)
                                  { return std::string_view(stored.declared.name); });
    if(part == parts.end())
        throw std::invalid_argument(std::format("the description declares no part '{}'", name));
    bool array = part->declared.max_bytes == 0;
    if(array ? bytes.size() != part->bytes : bytes.size() > part->bytes)
        throw std::invalid_argument(std::format("part '{}' of {} bytes; it takes {}{}", name,
                                                bytes.size(), array ? "" : "at most ",
                                                part->bytes));
    part->revisions.push_back({++revision, std::move(copy)});
    prune();
}
std::optional<std::string> PartStore::unwritten() const
{
    std::lock_guard lock(m);
    for(const auto &part : parts)
        if(part.revisions.empty())
            return part.declared.name;
    return {};
}
} // namespace TangoUcx::transport
