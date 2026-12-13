// SPDX-FileCopyrightText: 2026 Copyright contributors to the tango-ucx project
// SPDX-License-Identifier: LGPL-3.0-or-later
#include <tango-ucx/tango.h>
#include <transport.h>
#include <wire.h>

#include <tango/tango.h>

#include <algorithm>
#include <format>
#include <memory>
#include <optional>
#include <stdexcept>
#include <thread>

namespace TangoUcx
{
namespace
{
struct Commands
{
    std::string open, close;
};
// The UCX commands, whatever the device named them.
Commands discover(Tango::DeviceProxy &proxy)
{
    std::unique_ptr<Tango::CommandInfoList> list(proxy.command_list_query());
    Commands found;
    int other = -1;
    for(const auto &c : *list)
    {
        int major = transport::marker_major(c.in_type_desc);
        if(major < 0 || c.in_type != Tango::DEV_STRING || c.out_type != Tango::DEV_STRING)
            continue;
        if(major != wire::k_major)
        {
            other = major;
            continue;
        }
        std::string *name = c.in_type_desc == wire::k_open_marker    ? &found.open
                            : c.in_type_desc == wire::k_close_marker ? &found.close
                                                                     : nullptr;
        if(!name)
            continue;
        if(!name->empty())
            throw std::runtime_error(proxy.dev_name() + " has two sets of UCX commands");
        *name = c.cmd_name;
    }
    if(found.open.empty() || found.close.empty())
        throw std::runtime_error(
            other < 0 ? proxy.dev_name() + " has no UCX commands"
                      : proxy.dev_name() + " speaks tango-ucx/" + std::to_string(other) +
                            "; this library speaks tango-ucx/" + std::to_string(wire::k_major));
    return found;
}
std::string command(Tango::DeviceProxy &proxy, const std::string &name, std::string_view document)
{
    Tango::DeviceData in;
    in << std::string(document);
    std::string reply;
    proxy.command_inout(name, in) >> reply;
    return reply;
}
// Joins the instance `stream` names, or, without one, the instance UcxStream names now.
Subscription open_session(Tango::DeviceProxy &proxy, std::optional<std::string_view> stream,
                          Deadline deadline, SubscriptionOptions options,
                          std::shared_ptr<const transport::PartsView> held = {})
{
    auto names = discover(proxy);
    std::string read;
    if(!stream)
    {
        proxy.read_attribute("UcxStream") >> read;
        stream = read;
    }
    auto pending = transport::prepare(transport::parse_ucx_stream(*stream), std::move(options),
                                      std::move(held));
    auto reply = command(proxy, names.open, pending.open_message());
    // Close uses its own copy of the proxy: it may run after the caller's proxy is gone, and it
    // sets the timeout from the close deadline without touching the caller's.
    auto link = std::make_shared<Tango::DeviceProxy>(proxy);
    transport::Closer closer = [link, name = names.close](std::string_view document, Deadline d)
    {
        auto left = std::chrono::duration_cast<std::chrono::milliseconds>(
            d - std::chrono::steady_clock::now());
        link->set_timeout_millis(int(std::clamp<std::int64_t>(left.count(), 1, 60'000)));
        wire::Reply r;
        return wire::parse(command(*link, name, document), r) && r.status == wire::Ok;
    };
    return std::move(pending).start(reply, deadline, std::move(closer));
}
constexpr std::chrono::milliseconds k_starting{100};
Deadline in_five_seconds()
{
    return std::chrono::steady_clock::now() + std::chrono::seconds(5);
}
} // namespace

Subscription subscribe(Tango::DeviceProxy &proxy, SubscriptionOptions options)
{
    return subscribe(proxy, std::move(options), in_five_seconds());
}
Subscription subscribe(Tango::DeviceProxy &proxy, SubscriptionOptions options, Deadline deadline)
{
    if(!options.follow)
        return open_session(proxy, {}, deadline, options);
    // The follower's reads and Opens use their own copy of the proxy: they may run on the
    // subscription's thread, after the caller's proxy is gone.
    auto link = std::make_shared<Tango::DeviceProxy>(proxy);
    transport::Reopen reopen{[link]
                             {
                                 std::string stream;
                                 link->read_attribute("UcxStream") >> stream;
                                 return stream;
                             },
                             [link, options](std::string_view stream, Deadline d,
                                             std::shared_ptr<const transport::PartsView> held)
                             { return open_session(*link, stream, d, options, std::move(held)); }};
    // A device server that is starting is read every 100 ms at most. A series that refused the
    // Open is passed over until UcxStream names another.
    std::uint64_t passed = 0;
    bool found = false;
    for(auto wait = std::chrono::milliseconds(2);; wait = std::min(wait * 2, k_starting))
    {
        try
        {
            // Once the server answers: a device without UCX commands, or of another version,
            // throws here at once.
            if(!found)
            {
                discover(*link);
                found = true;
            }
            auto stream = reopen.stream();
            auto offer = transport::parse_ucx_stream(stream);
            if(offer.instance_id != passed)
                try
                {
                    return transport::follow(reopen.open(stream, deadline, {}), reopen);
                }
                catch(const transport::Refused &refused)
                {
                    if(!refused.later && !refused.again)
                        throw;
                    if(refused.later)
                        passed = offer.instance_id;
                }
        }
        catch(const Tango::DevFailed &) // not up yet, or no series has begun
        {
        }
        auto now = std::chrono::steady_clock::now();
        if(now >= deadline)
            throw std::runtime_error(proxy.dev_name() +
                                     ": no series to follow before the deadline");
        std::this_thread::sleep_for(std::min<Deadline::duration>(wait, deadline - now));
    }
}
} // namespace TangoUcx
