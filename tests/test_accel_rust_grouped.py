"""Conformance for fused, first-seen Rust numeric groups."""
from array import array

import pytest

from serif import Schema, SerifValueError, Table, Vector
from serif._table import grouping
from serif._table._rust import aggregation as rust


native = pytest.mark.skipif(
    not hasattr(rust._rs, 'IntGroups'), reason='Rust grouped reductions unavailable'
)


@native
def test_cancellation_and_repeated_source(monkeypatch):
    t = Table({'k': [7] * 30_000, 'x': [1e16, 1., -1e16] * 10_000})

    def unexpected(*args, **kwargs):
        raise AssertionError('materialized group slices')

    monkeypatch.setattr(grouping, 'build_partition_index', unexpected)
    alone = t.aggregate('k', {'s': t.x.sum})
    mixed = t.aggregate('k', {
        'n': t.x.count, 's': t.x.sum, 'm': t.x.mean, 'again': t.x.stats.mean,
    })
    assert mixed.column_names() == ['k', 'n', 's', 'm', 'again']
    assert list(alone.s) == list(mixed.s) == [10000.]
    assert list(mixed.n) == [30000]
    assert list(mixed.m) == list(mixed.again) == [1 / 3]


@native
@pytest.mark.parametrize('x', [
    [2**63 - 1, 4, None, 2**63 - 1, 2, -7, None],
    [1.25, None, None, 2., None, 0., None],
    [2, 1, None, 4, 3, 9, None],
])
def test_nullable_keys_multiple_columns_and_exact_means(monkeypatch, x):
    t = Table({'k': [None, -7, 2**62, None, -7, 0, 2**62],
               'x': x, 'y': [None, 2., 1., 3., -1., 1., None]})

    def run():
        return t.aggregate('k', {
            's': t.x.sum, 'm': t.x.mean, 'sy': t.y.sum, 'n': t.x.count,
        })

    actual = run()
    monkeypatch.setattr(rust, '_USE_RUST', False)
    reference = run()
    assert list(actual.k) == [None, -7, 2**62, 0]
    for a, b in zip(actual.cols(), reference.cols(), strict=True):
        assert list(a) == list(b)
        assert a.schema() == b.schema()
        assert type(a._storage) is type(b._storage)


@native
def test_mean_preserves_lossless_promotion_error(monkeypatch):
    t = Table({'k': [0, 0, 1, 1], 'x': [2**63 - 1, 2**63 - 1, 4, 1]})
    for enabled in (True, False):
        monkeypatch.setattr(rust, '_USE_RUST', enabled)
        with pytest.raises(SerifValueError, match='exactly as float'):
            t.aggregate('k', {'m': t.x.mean})


@native
def test_all_null_and_declines():
    t = Table({'k': [2, 1], 'x': Vector([None, None], dtype=Schema(float, True))})
    out = t.aggregate('k', {'s': t.x.sum, 'm': t.x.mean, 'n': t.x.count})
    assert list(out.s) == [0., 0.]
    assert list(out.m) == [None, None]
    assert list(out.n) == [0, 0]
    groups = rust._rs.IntGroups(array('q', [1, 1]))
    assert groups.floats(array('d', [1e308, 1e308])) is None
    assert groups.floats(array('d', [float('nan'), 2.])) is None
    with pytest.raises(ValueError, match='length'):
        groups.integers(array('q', [1]))
    with pytest.raises(ValueError, match='short validity'):
        groups.integers(array('q', [1, 2]), b'')


def test_whole_table_avoids_gather(monkeypatch):
    t = Table({'x': [1, None, 2]})

    def unexpected(*args):
        raise AssertionError('gathered the entire source column')

    monkeypatch.setattr(grouping, 'take_storage', unexpected)
    out = t.aggregate({'s': t.x.sum, 'm': t.x.mean, 'n': t.x.count})
    assert list(out.s) == [3]
    assert list(out.m) == [1.5]
    assert list(out.n) == [2]


@native
def test_group_sizes_include_missing_rows(monkeypatch):
    t = Table({'k': [None, 1, None, 2, 1], 'x': [None, 3, None, 1, None],
               'y': [2, 3, 4, 5, 6]})

    def unexpected(*args, **kwargs):
        raise AssertionError('len fell back to group slicing')

    monkeypatch.setattr(grouping, 'build_partition_index', unexpected)
    for ops in ({'rows': len}, {'s': t.y.sum, 'rows': len},
                {'rows': len, 'known': t.x.count, 'again': len, 's': t.x.sum}):
        result = t.aggregate('k', ops)
        assert result.column_names() == ['k', *ops]
        assert list(result.k) == [None, 1, 2]
        assert list(result.rows) == [2, 2, 1]
        assert result.rows.schema() == Schema(int, False)
    assert list(result.known) == [0, 1, 1]
    assert list(result.again) == [2, 2, 1]
    assert list(result.s) == [0, 3, 1]


@native
def test_composite_reductions(monkeypatch):
    t = Table({'a': [-1, 0, -1, -1], 'b': [2, 2, 3, 2], 'x': [3, None, 1, 4]})

    def run():
        return t.aggregate(['a', 'b'], {'s': t.x.sum, 'm': t.x.mean, 'n': len})

    with monkeypatch.context() as patch:
        patch.setattr(rust, '_USE_RUST', False)
        expected = run()
    monkeypatch.setattr(grouping, 'build_partition_index', pytest.fail)
    actual = run()
    assert actual.to_dict() == expected.to_dict()
    assert [c.schema() for c in actual.cols()] == [c.schema() for c in expected.cols()]


@native
def test_composite_overflow_falls_back():
    t = Table({'a': [-(2**63), 0, 0], 'b': [2, 2, 2]})
    assert list(t.aggregate(['a', 'b'], {'n': len}).n) == [1, 2]


@native
@pytest.mark.parametrize('keys', [['a'], ['a', 'b']])
def test_window_broadcast(monkeypatch, keys):
    t = Table({'a': [-1, 0, -1, -1], 'b': [2, 2, 3, 2], 'x': [3, None, 1, 4]})

    def run():
        return t.window(keys, {'s': t.x.sum, 'm': t.x.mean, 'n': len})

    with monkeypatch.context() as patch:
        patch.setattr(rust, '_USE_RUST', False)
        expected = run()
    monkeypatch.setattr(grouping, 'build_partition_index', pytest.fail)
    actual = run()
    assert actual.to_dict() == expected.to_dict()
    assert [c.schema() for c in actual.cols()] == [c.schema() for c in expected.cols()]


@native
@pytest.mark.parametrize('data', [
    {'a': [None, 0, None, -1, 0]},
    {'a': [-1, 0, -1, -1, 0], 'b': [2, 2, 3, 2, 2]},
])
def test_unique_first_indices(data):
    t = Table(data, name='source')
    assert rust.first_indices([c._storage for c in t.cols()]) == (
        [0, 1, 3] if len(data) == 1 else [0, 1, 2]
    )
    result = t.unique()
    assert result._name == 'source'
    expected = {'a': [None, 0, -1]} if len(data) == 1 else {'a': [-1, 0, -1], 'b': [2, 2, 3]}
    assert result.to_dict() == expected
