"""Parity and routing for speculative numeric list construction."""
from array import array

import pytest

from serif import Vector
from serif._execution import DECLINED
from serif._vector import construction
from serif._vector._rust import construction as rust


@pytest.mark.skipif(not hasattr(rust._rs, 'pack_int64'), reason='Rust packing unavailable')
@pytest.mark.parametrize('values', [
    [-(2**63), -1, 0, 2**63 - 1] * 32,
    [-0.0, 1.25, float('inf'), -3.5] * 32,
])
def test_dense_list_skips_python_inference(monkeypatch, values):
    expected = Vector(tuple(values))
    monkeypatch.setattr(construction, '_collect_and_infer',
                        lambda *_: pytest.fail('unexpected Python inference'))
    result = Vector(values, name='sales')
    values[0] = 42
    assert result._name == 'sales'
    assert type(result) is type(expected)
    assert result._dtype == expected._dtype
    assert result._storage._data.tobytes() == expected._storage._data.tobytes()


@pytest.mark.parametrize('last', [None, True, 1.5, 'missing', 2**63, -(2**63)-1])
def test_late_mismatch_restarts_inference(last):
    values = [1] * 255 + [last]
    result = Vector(values)
    expected = Vector(tuple(values))
    assert result._dtype == expected._dtype
    assert list(result) == list(expected)


def test_missing_kernel(monkeypatch):
    monkeypatch.setattr(rust, '_rs', None)
    assert rust.pack_dense([1] * 128, int) is DECLINED
    assert list(Vector(list(range(256)))) == list(range(256))


@pytest.mark.skipif(not hasattr(rust._rs, 'pack_int64'), reason='Rust packing unavailable')
def test_kernel_declines():
    class CustomInt(int):
        pass

    out = array('q', [0])
    assert not rust._rs.pack_int64([1, 2], out)
    assert not rust._rs.pack_int64([True], out)
    assert not rust._rs.pack_int64([CustomInt(1)], out)
    assert not rust._rs.pack_float64([1], array('d', [0]))
