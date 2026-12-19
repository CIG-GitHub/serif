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


@pytest.mark.skipif(not hasattr(rust._rs, 'masked_int_sum'), reason='Rust masked sum unavailable')
def test_masked_sum_snapshot_and_materialization():
    from serif import Table
    hi = 2**63 - 1
    t = Table({'a': [hi, -1, hi, 4]})
    mask = Vector([True, False, True, False])
    result = t[mask].a
    t[0, 'a'] = 0
    mask[1] = True
    assert result.sum() == 2 * hi
    assert result._storage.pending is not None
    assert list(result) == [hi, hi]
    assert result._storage.pending is None
    result = result.copy()
    result[1] = 1
    assert result.sum() == hi + 1


@pytest.mark.skipif(not hasattr(rust._rs, 'masked_int_sum'), reason='Rust masked sum unavailable')
def test_masked_sum_extremes_and_length():
    lo = -(1 << 63)
    values = array('q', [lo, 1, lo])
    assert rust._rs.masked_int_sum(values, bytes([1, 0, 255])) == 2 * lo
    with pytest.raises(ValueError, match='length mismatch'):
        rust._rs.masked_int_sum(values, bytes([1]))


def test_filtered_batch_snapshot():
    from serif import Table
    t = Table({'a': [2, 3, 4], 'keep': [True, False, True]})
    with t.batch() as m:
        result = m.a[m.keep]
        other = Vector([5, 6, 7])[m.keep]
        m.a[0] = 10
        m.keep[1] = True
        assert result.sum() == 6
        assert other.sum() == 12
        assert list(result) == [2, 4]


@pytest.mark.skipif(not hasattr(rust._rs, 'filter_int64'), reason='Rust filter unavailable')
@pytest.mark.parametrize('code', ['q', 'd'])
def test_filter_block_boundaries(code):
    kernel = rust._rs.filter_int64 if code == 'q' else rust._rs.filter_float64
    for n in range(29, 82):
        # Include negative zero and a quiet NaN with a nonzero payload.
        bits = array('Q', [0x8000000000000000, 0x7ff8000000000042, *range(n - 2)])
        values = array(code)
        values.frombytes(bits.tobytes())
        for mask in (bytes([255])*n, bytes(i % 3 for i in range(n)), bytes([1])*8 + bytes(n-8)):
            expected = array('Q', (x for x, keep in zip(bits, mask) if keep))
            out = array(code, [0]) * len(expected)
            kernel(values, mask, out)
            assert out.tobytes() == expected.tobytes()
            with pytest.raises(ValueError, match='output length'):
                kernel(values, mask, out[:-1])
