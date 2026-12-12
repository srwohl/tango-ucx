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
// UcxStream, which subscribers read, and the diagnostics. None pushes events: clients poll.
void install_ucx_attributes(std::vector<Tango::Attr *> &);
void attach_publisher(Tango::DeviceImpl &, Publisher &);
// Returns once no UCX command or attribute read is inside the publisher.
void detach_publisher(Tango::DeviceImpl &);
// Finds the UCX commands, reads UcxStream, opens a session of the options' delivery and waits for
// the publisher's Ready, for five seconds or until the deadline. With `follow` it waits until the
// deadline for a series it can join: a device server not up yet, or a series an every
// subscription can no longer join, is read again until a later one comes. The subscription then
// goes on to each later series through next, and reads UcxStream only once a session has ended.
// A device without UCX commands, or of another version, throws at once.
Subscription subscribe(Tango::DeviceProxy &, SubscriptionOptions = {});
Subscription subscribe(Tango::DeviceProxy &, SubscriptionOptions, Deadline);

} // namespace TangoUcx
