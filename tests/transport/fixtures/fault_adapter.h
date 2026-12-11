// SPDX-FileCopyrightText: 2026 Copyright contributors to the tango-ucx project
// SPDX-License-Identifier: LGPL-3.0-or-later
#pragma once

#include "pair.h"
#include "raw_peer.h"

#include <algorithm>
#include <vector>

namespace TangoUcx::test
{
struct FaultAdapter
{
    static transport::Closer lose_close_fence()
    {
        return [](std::string_view, Deadline) { return false; };
    }
};

} // namespace TangoUcx::test
