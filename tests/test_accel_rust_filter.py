"""Native filter routing and stable compaction."""
from array import array

import pytest

from serif import Vector
from serif._execution import DECLINED
from serif._vector._rust import selection as rust


@pytest.mark.skipif(not hasattr(rust._rs, 'filter_int64'), reason='Rust filter unavailable')
@pytest.mark.parametrize('dtype', [int, float])
@pytest.mark.parametrize('bits', [[False]*9, [True]*9, [True, False]*65, [False]*64+[True]])
def test_filter(monkeypatch, dtype, bits):
    values = [dtype(i - 50) for i in range(len(bits))]
    v, m = Vector(values), Vector(bits)
    from serif._vector._numpy import selection
    monkeypatch.setattr(selection, 'filter_storage', lambda *_: pytest.fail('unexpected fallback'))
    assert list(v[m]) == [x for x, keep in zip(values, bits) if keep]


def test_decline_nullable():
    v = Vector([1, 2])._storage
    m = Vector([True, False])._storage
    assert rust.filter_storage(Vector([1, None])._storage, m) is DECLINED
    assert rust.filter_storage(v, Vector([True, None])._storage) is DECLINED


@pytest.mark.skipif(not hasattr(rust._rs, 'filter_int64'), reason='Rust filter unavailable')
def test_buffer_validation():
    values = array('q', [1, 2])
    with pytest.raises(ValueError, match='overlapping'):
        rust._rs.filter_int64(values, b'11', values)
    with pytest.raises(ValueError, match='mask length'):
        rust._rs.filter_int64(values, b'1', array('q', [0]))
    with pytest.raises(ValueError, match='output length'):
        rust._rs.filter_int64(values, b'11', array('q', [0]))


def test_deferred_count_survives_mask_edit():
    from serif import Table
    table = Table({'a': [1, 2, 3], 'b': [1.5, 2.5, 3.5]})
    mask = Vector([True, False, True])
    selected = table[mask]
    assert mask._storage._selected_count == 2
    assert list(selected.a) == [1, 3]
    mask[0] = False
    assert list(selected.b) == [1.5, 3.5]
    assert list(table[mask].a) == [3]


@pytest.mark.skipif(not hasattr(rust._rs, 'filter_int64'), reason='Rust filter unavailable')
def test_table_filter_does_not_recount_each_column():
    from serif import Table

    class NoRecount(bytearray):
        def count(self, *args):
            pytest.fail('unexpected mask recount')

    mask = Vector([True, False, True])
    table = Table({'a': [1, 2, 3], 'b': [1.5, 2.5, 3.5]})
    selected = table[mask]
    mask._storage._data = NoRecount(mask._storage._data)
    assert list(selected.a) == [1, 3]
    assert list(selected.b) == [1.5, 3.5]
