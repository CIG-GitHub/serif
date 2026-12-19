"""Exact native integer sum and optional-backend routing."""
from array import array
import random

import pytest

from serif import Schema, Vector
from serif._execution import DECLINED
from serif._vector._rust import reductions as rust


LO = -(1 << 63)
HI = (1 << 63) - 1
requires_kernel = pytest.mark.skipif(
    not hasattr(rust._rs, 'int_sum'), reason='Rust integer sum unavailable'
)


@requires_kernel
@pytest.mark.parametrize('values', [
    [], [None] * 19, [HI] * 33, [LO] * 33, [HI, None, LO] * 19,
    [0, -1, None, 1 << 32, -(1 << 32), HI, None, LO, HI],
])
def test_exact_sum(values):
    v = Vector(values, dtype=Schema(int, None in values))
    expected = sum(x for x in values if x is not None)
    assert rust.sum_int(v._storage) == v.sum() == expected
    assert type(v.sum()) is int


@requires_kernel
def test_bitmap_and_random_inputs():
    rng = random.Random(42)
    for n in range(1, 130):
        data = array('q', (rng.randint(LO, HI) for _ in range(n)))
        mask = rng.randbytes((n + 7) // 8)
        expected = sum(x for i, x in enumerate(data) if mask[i // 8] & (1 << (i % 8)))
        assert rust._rs.int_sum(data, mask) == expected
        assert rust._rs.int_sum(data) == sum(data)
    with pytest.raises(ValueError, match='short validity'):
        rust._rs.int_sum(data, mask[:-1])


def test_fallback(monkeypatch):
    huge = Vector([1 << 100, -2])
    assert rust.sum_int(huge._storage) is DECLINED
    assert huge.sum() == (1 << 100) - 2
    assert rust.sum_int(Vector([1.])._storage) is DECLINED
    monkeypatch.setattr(rust, '_USE_RUST', False)
    v = Vector([HI, None, HI])
    assert rust.sum_int(v._storage) is DECLINED
    assert v.sum() == HI * 2
