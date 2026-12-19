import math
from array import array

import pytest

from serif import Schema, Vector
from serif._execution import DECLINED
from serif._vector._rust import reductions as rust


pytestmark = pytest.mark.skipif(not rust._USE_RUST, reason='Rust extension unavailable')


@pytest.mark.parametrize('gap', [[], [None]])
def test_cancellation(gap):
    v = Vector(([1e16, 1., -1e16] + gap) * 10_000)
    assert rust.reduce_float(v._storage, mean=False) == 10_000.
    assert v.sum() == v.math.fsum() == 10_000.
    assert v.mean() == v.stats.mean() == 1 / 3


@pytest.mark.parametrize('values', [
    [], [None] * 9, [-0.0], [-0.0, None, 0.0],
    [0.1, 0.2, -0.3] * 17, [1., None, 2.5, -4.] * 9 + [3.],
])
def test_float_results(values):
    v = Vector(values, dtype=Schema(float, None in values))
    known = [x for x in values if x is not None]
    total = math.fsum(known)
    assert type(v.sum()) is float
    assert v.sum() == total
    if not total:
        assert math.copysign(1., v.sum()) == 1.
    if known:
        assert type(v.mean()) is float
        assert v.mean() == total / len(known)
        if not total:
            assert math.copysign(1., v.mean()) == 1.
    else:
        assert v.mean() is None


@pytest.mark.parametrize('values', [
    [math.nan], [math.inf, None], [-math.inf], [math.inf, -math.inf],
    [1e308, 1e308, -1e308], [1e308, None, 1e308, -1e308],
])
@pytest.mark.filterwarnings('ignore::RuntimeWarning')
def test_exceptional_inputs_use_existing_backend(values, monkeypatch):
    v = Vector(values)
    assert rust.reduce_float(v._storage, mean=False) is DECLINED
    actual = v.sum(), v.mean()
    monkeypatch.setattr(rust, '_USE_RUST', False)
    for result, expected in zip(actual, (v.sum(), v.mean())):
        assert result == expected or (math.isnan(result) and math.isnan(expected))


def test_bitmap_and_declines(monkeypatch):
    data = array('d', [1., math.inf, 3.])
    assert rust._rs.float_sum(data, bytes([5])) == (4., 2)
    with pytest.raises(ValueError):
        rust._rs.float_sum(data, b'')
    assert rust.reduce_float(Vector([1])._storage, mean=False) is DECLINED
    monkeypatch.setattr(rust, '_USE_RUST', False)
    assert rust.reduce_float(Vector([1.])._storage, mean=True) is DECLINED
