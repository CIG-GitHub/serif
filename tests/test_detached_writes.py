"""Ordinary edits can replace typed buffers without walking unchanged values."""

from datetime import date, datetime

import pytest

from serif import Table, Vector


@pytest.mark.parametrize('value', [7, 1.25, True, date(2024, 1, 1), datetime(2024, 1, 1)])
def test_detached_write_copies_values_and_validity_without_iteration(value, monkeypatch):
    t = Table({'x': [value, None, value]})
    snapshot = t.x
    row = t[1]

    def unexpected_iteration(self):
        pytest.fail('materialized the old column')

    with monkeypatch.context() as patch:
        patch.setattr(type(snapshot._storage), '__iter__', unexpected_iteration)
        t[[0, 1], 'x'] = [None, value]

    assert list(t.x) == [None, value, value]
    assert list(snapshot) == [value, None, value]
    assert row[0] is None
    assert t.x.schema() == snapshot.schema()


def test_detached_write_declines_out_of_range_integer():
    v = Vector([1, 2, 3])
    before = v.copy()
    v[1] = 2**80
    assert list(v) == [1, 2**80, 3]
    assert list(before) == [1, 2, 3]
