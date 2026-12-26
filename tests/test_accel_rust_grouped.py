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


@native
def test_window_ids_validate_buffer_and_preserve_first_seen_order():
    groups = rust._rs.IntGroups(array('q', [9, -1, 9, 3, -1]))
    ids = array('q', [0]) * 5
    groups.write_ids(ids)
    assert list(ids) == [0, 1, 0, 2, 1]
    with pytest.raises(ValueError, match="length mismatch"):
        groups.write_ids(array('q', [0]))


@native
def test_window_reuses_packed_ids_across_outputs(monkeypatch):
    from serif._table import aggregation

    t = Table({'k': [None, 1, None, 1], 'x': [2.5, None, 4.5, None]})
    gather = aggregation.take_pad_storage
    seen = []

    def record(storage, indices):
        seen.append(indices)
        return gather(storage, indices)

    monkeypatch.setattr(aggregation, 'take_pad_storage', record)
    result = t.window('k', {'s': t.x.sum, 'm': t.x.mean, 'n': t.x.count})
    assert result.to_dict() == {
        'k': [None, 1, None, 1], 's': [7., 0., 7., 0.],
        'm': [3.5, None, 3.5, None], 'n': [2, 0, 2, 0],
    }
    assert len(seen) == 3
    assert isinstance(seen[0], memoryview) and seen[0].format == 'q'
    assert seen[0] is seen[1] is seen[2]


@native
def test_window_broadcast_preserves_wide_integer_totals():
    t = Table({'k': [1, 2, 1], 'x': [2**62, 3, 2**62]})
    result = t.window('k', {'total': t.x.sum})
    assert list(result.total) == [2**63, 3, 2**63]


@native
@pytest.mark.parametrize('a,b', [
    ([None, 0, None, 0, None, -1, -1], [0, None, 0, 0, None, 1, 1]),
    (['', None, '', '猫', None, 'é', 'e\u0301'], [0, 0, 0, None, None, 1, 1]),
    ([1, 2, 1, 2, 2, 1, 2], ['x', '', 'x', 'x', '', '\x00', None]),
    (['', None, '', '猫', None, 'é', 'e\u0301'], ['x', 'x', 'x', '', None, '', '']),
    ([None, -(2**63), None, 2**63 - 1, 0, 0, None], [0, 0, 1, 0, 1, 1, 0]),
])
def test_encoded_coordinates_match_python(monkeypatch, a, b):
    t = Table({'a': a, 'b': b, 'x': [2, 1, None, 4, 3, 9, None]})
    key = t['a', 'b']
    reductions = {'s': t.x.sum, 'n': len, 'avg': t.x.mean}

    def run():
        return (t.aggregate(['a', 'b'], reductions),
                t.window(['a', 'b'], reductions), key.unique())

    with monkeypatch.context() as patch:
        patch.setattr(rust, '_USE_RUST', False)
        expected = run()
    monkeypatch.setattr(grouping, 'build_partition_index', pytest.fail)
    rows = list(zip(a, b, strict=True))
    first = [rows.index(row) for row in dict.fromkeys(rows)]
    assert rust.first_indices([c._storage for c in key.cols()]) == first
    for result, reference in zip(run(), expected, strict=True):
        assert result.column_names() == reference.column_names()
        assert result.to_dict() == reference.to_dict()
        assert [c.schema() for c in result.cols()] == [c.schema() for c in reference.cols()]


@native
def test_mixed_key_buffer_validation():
    mixed = rust._rs.IntGroups.mixed
    ints = (array('q', [0, 1]), None, None)
    with pytest.raises(ValueError, match='offsets'):
        mixed([ints, (None, (b'x', array('I', [0, 2, 1])), None)])
    with pytest.raises(ValueError, match='validity'):
        mixed([ints, (None, (b'x', array('I', [0, 0, 1])), b'')])
    assert mixed([ints, (None, (b'x', array('I', [0, 1])), None)]) is None
