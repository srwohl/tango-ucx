// SPDX-FileCopyrightText: 2026 Copyright contributors to the tango-ucx project
// SPDX-License-Identifier: LGPL-3.0-or-later
#include <tango-ucx/tango.h>
#include <tango-ucx/testing.h>

int main()
{
    // From the Tango archive, and so cppTango is linked. every is overloaded: this is the one
    // that reads UcxStream itself.
    TangoUcx::Subscription (*subscribe)(Tango::DeviceProxy &, TangoUcx::SubscriptionOptions) =
        &TangoUcx::every;
    TangoUcx::Batch batch;                         // from the transport archive
    auto *stream = &TangoUcx::testing::ucx_stream; // testing.h is installed
    return subscribe && stream && batch.frames() == 0 ? 0 : 1;
}
