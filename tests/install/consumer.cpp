// SPDX-FileCopyrightText: 2026 Copyright contributors to the tango-ucx project
// SPDX-License-Identifier: LGPL-3.0-or-later
#include <tango-ucx/tango.h>

int main()
{
    // From the Tango archive, and so cppTango is linked. every is overloaded: this is the one
    // that reads UcxStream itself.
    TangoUcx::Subscription (*subscribe)(Tango::DeviceProxy &, TangoUcx::SubscriptionOptions) =
        &TangoUcx::every;
    TangoUcx::Batch batch; // from the transport archive
    return subscribe && batch.frames() == 0 ? 0 : 1;
}
