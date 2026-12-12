# SPDX-FileCopyrightText: 2026 Copyright contributors to the tango-ucx project
# SPDX-License-Identifier: LGPL-3.0-or-later

import json

import pytest

from tango_ucx import _core


@pytest.fixture
def ucx_stream():
    return json.dumps(
        {
            "interface": "tango-ucx-stream/0.3",
            "instance_id": 12648430,
            "element": "u16",
            "shape": [4, 8],
            "field_bytes": 8,
            "field_dtype": "[('timestamp','<f8')]",
            "allow_every": True,
            "max_sessions": 4,
        }
    )


def test_start_calls_the_python_closer_after_an_accepted_open_cannot_reach_ready(ucx_stream):
    pending = _core.prepare(ucx_stream, "latest", 8 << 20, 1, 0.01, 0.0, False, "")
    session = json.loads(pending.open_message())["session"]
    calls = []

    def closer(document, remaining_seconds):
        calls.append((json.loads(document), remaining_seconds))
        return True

    reply = '{"interface":"tango-ucx-reply/0.3","status":"ok"}'
    with pytest.raises(RuntimeError, match="endpoint"):
        pending.start(reply, closer, 0.5)

    assert len(calls) == 1
    assert calls[0][0] == {
        "interface": "tango-ucx-close/0.3",
        "session": session,
    }
    assert calls[0][1] > 0
