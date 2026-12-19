"""Batch writes must never escape through shared buffers or validity bits."""
from datetime import date, datetime

import pytest

from serif import Table, Vector
from serif.errors import SerifTypeError


@pytest.mark.parametrize("first, replacement", [
    (1, 9), (1.5, 3.5), (True, False),
    (date(2020, 1, 1), date(2021, 1, 1)),
    (datetime(2020, 1, 1), datetime(2021, 1, 1)),
])
def test_batch_snapshots_survive_exception(first, replacement):
    t = Table({"x": [first, None]})
    with pytest.raises(RuntimeError, match="abort"):
        with t.batch():
            frozen = t.copy().freeze()
            vector = t.x.copy()
            projected = t[["x"]]
            renamed = t.rename_columns({"x": "y"})
            row = t[0]
            t.x[0] = replacement
            t[1, "x"] = first
            assert list(frozen.x) == [first, None]
            raise RuntimeError("abort")
    assert list(t.x) == [replacement, first]
    assert row.x == first
    for snap in (frozen.x, vector, projected.x, renamed.y):
        assert list(snap) == [first, None]
    vector[0] = None
    assert t.x[0] == replacement


@pytest.mark.parametrize("attr", ["x", "x__0"])
def test_batch_replacement_does_not_borrow_caller_buffers(attr):
    source = Vector([10, None]).freeze()
    t = Table({"x": [1, 2]})
    with t.batch():
        setattr(t, attr, source)
        t.x[0] = 20
        t.x[1] = 30
    assert list(source) == [10, None]
    assert list(t.x) == [20, 30]


def test_pre_batch_handle_never_gains_write_permission():
    t = Table({"x": [1, 2]})
    old = t.x
    with t.batch():
        t.x[0] = 3
        with pytest.raises(SerifTypeError):
            old[0] = 4
    assert list(old) == [1, 2]
    assert list(t.x) == [3, 2]


def test_unary_result_retains_validity_bits():
    t = Table({"x": [1, None]})
    with t.batch():
        result = (-t.x).freeze()
        t.x[1] = 2
        t.x[0] = None
    assert list(result) == [-1, None]


def test_deferred_selection_keeps_mask_from_other_active_batch():
    t = Table({"x": [1, 2]})
    flags = Table({"keep": [True, False]})
    with flags.batch():
        selected = t[flags.keep]
        flags.keep[0] = False
    assert len(selected) == 1
    assert list(selected.x) == [1]
