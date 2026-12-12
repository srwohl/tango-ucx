# SPDX-FileCopyrightText: 2026 Copyright contributors to the tango-ucx project
# SPDX-License-Identifier: LGPL-3.0-or-later

import types

import numpy as np
import pytest

import tango_ucx


@pytest.mark.parametrize("budget", [0, "0B", True, "12MB"])
def test_budget_must_be_positive_and_use_supported_units(budget):
    with pytest.raises(ValueError, match="budget"):
        tango_ucx.subscribe("sys/test/1", budget=budget)


@pytest.mark.parametrize("memory", ["cuda", "cuda:", "cuda:-1", "cuda:01", "pinned", "pinned:-1", "pinned:01", "gpu:0", 0, None])
def test_memory_must_be_host_or_a_numbered_cuda_gpu(memory):
    with pytest.raises(ValueError, match="memory must be 'host', 'cuda:N' or 'pinned:N'"):
        tango_ucx.subscribe("sys/test/1", memory=memory)


@pytest.mark.parametrize("option", ["max_wait", "max_rate"])
def test_time_options_reject_booleans(option):
    with pytest.raises(ValueError, match=f"{option} must be a non-negative number"):
        tango_ucx.subscribe("sys/test/1", delivery=tango_ucx.Delivery.LATEST, **{option: True})


def test_cached_records_preserve_and_isolate_nested_dtype_metadata():
    from tango_ucx.subscription import Batch

    nested = np.dtype([("tag", "u1"), (("value_title", "value"), "<u8")], align=True)
    dtype = np.dtype([
        ("index", "<u8"), (("angle_title", "angle"), ">f8"),
        ("nested", nested), ("samples", ">u4", (2,)),
    ], align=True)
    records = np.zeros(2, dtype=dtype)
    batch = Batch(types.SimpleNamespace(records=records))
    first = batch.records
    assert first.dtype == dtype
    assert first.dtype.isalignedstruct
    assert first.dtype.fields["nested"][0].isalignedstruct
    assert first.dtype.fields["nested"][0].fields["value"][1] == 8
    assert first.dtype.fields["angle"][2] == "angle_title"
    assert first.dtype.fields["angle"][0].byteorder == ">"
    assert first.dtype.fields["samples"][0].subdtype[0].byteorder == ">"
    first.dtype.fields["nested"][0].names = ("changed_tag", "changed_value")
    first.dtype.names = ("changed_index", "changed_angle", "changed_nested", "changed_samples")
    subsequent = batch.records
    assert subsequent.dtype == dtype
    assert subsequent.dtype.fields["nested"][0].fields["value"][2] == "value_title"
    assert subsequent.strides == records.strides
    assert np.shares_memory(subsequent, first)
    assert not subsequent.flags.writeable
