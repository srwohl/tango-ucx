// SPDX-FileCopyrightText: 2026 Copyright contributors to the tango-ucx project
// SPDX-License-Identifier: LGPL-3.0-or-later
#pragma once

#include <tango-ucx/tango.h>

#include <string_view>

namespace TangoUcx::detail
{
// Joins the exact instance a UcxStream document names: the publisher refuses the Open once another
// instance has begun. The deadline bounds the wait for the publisher's Ready.
Subscription join(Tango::DeviceProxy &, std::string_view stream, Deadline, const FollowerOptions &);
} // namespace TangoUcx::detail
