"""
Conformance tests for the OPTIONAL Rust integer join
probe (serif._table._rust.joins.probe_int64); date keys exercise the int32
entry point as day ticks.

The guarantee under test: every join flavor and cardinality setting returns
an IDENTICAL table (row order, values, schemas, storage types) and raises
the IDENTICAL diagnostic whether the Rust probe runs or every accelerator
is off. Unlike the NumPy probes, the Rust probe also takes nullable keys
(nulls never match) and many-to-many right sides, so those are pinned here.

Skipped entirely when the extension isn't built.
"""

import random
from datetime import date
from datetime import datetime
from datetime import timedelta

import pytest

pytest.importorskip("serif._rust")

from serif import Table
from serif import Vector
from serif._execution import DECLINED
from serif._table._numpy import joins as numpy_joins
from serif._table._rust import joins as rust_joins
from serif._vector._numpy import selection as numpy_selection
from serif._vector.dtype import Schema
from serif.errors import SerifValueError


I64_MAX = 2**63 - 1
I64_MIN = -2**63

FLAVORS = ['inner_join', 'left_join', 'full_join']
CARDINALITY = [
    (False, False),
    (False, True),
    (True, False),
    (True, True),
]


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _all_pure(fn, monkeypatch):
    with monkeypatch.context() as m:
        m.setattr(rust_joins, '_USE_RUST', False)
        m.setattr(numpy_joins, '_USE_NUMPY', False)
        m.setattr(numpy_selection, '_USE_NUMPY', False)
        return fn()


def _assert_tables_identical(expected, actual):
    assert actual.column_names() == expected.column_names()
    assert len(actual) == len(expected)
    for expected_col, actual_col in zip(expected.cols(), actual.cols()):
        assert type(actual_col._storage) is type(expected_col._storage)
        expected_schema = expected_col.schema()
        actual_schema = actual_col.schema()
        if expected_schema is None:
            assert actual_schema is None
        else:
            assert actual_schema.kind is expected_schema.kind
            assert actual_schema.nullable is expected_schema.nullable
        assert list(actual_col) == list(expected_col)


def _outcome(fn):
    try:
        return 'ok', fn()
    except SerifValueError as error:
        return 'error', str(error)


def _conform(make, monkeypatch):
    expected = _outcome(lambda: _all_pure(make, monkeypatch))
    actual = _outcome(make)
    assert actual[0] == expected[0], (expected, actual)
    if expected[0] == 'error':
        assert actual[1] == expected[1]
    else:
        _assert_tables_identical(expected[1], actual[1])


def _join(flavor, left_keys, right_keys, expect_left_unique, expect_right_unique,
          kind=int):
    # Explicit schema: empty or all-null keys would otherwise infer object.
    typed_keys = lambda keys: Vector(keys, dtype=Schema(kind, None in keys))

    def make():
        left = Table({
            'key': typed_keys(left_keys),
            'lv': [f'l{i}' for i in range(len(left_keys))],
        })
        right = Table({
            'key': typed_keys(right_keys),
            'rv': list(range(len(right_keys))),
        })
        return getattr(left, flavor)(
            right,
            'key',
            'key',
            expect_left_unique=expect_left_unique,
            expect_right_unique=expect_right_unique,
        )
    return make


@pytest.fixture
def engaged(monkeypatch):
    """Record whether each Rust probe accelerated (True) or declined."""
    calls = []
    orig = rust_joins.probe_int64

    def spy(*args):
        result = orig(*args)
        calls.append(result is not DECLINED)
        return result

    monkeypatch.setattr(rust_joins, 'probe_int64', spy)
    return calls


# ---------------------------------------------------------------------------
# Conformance
# ---------------------------------------------------------------------------

CASES = {
    'unique': ([3, 1, 2, 4], [2, 3, 5]),
    'many_to_many': ([2, 1, 2, 7], [2, 9, 2, 1, 2]),
    'left_dups': ([5, 6, 5, 6, 8], [6, 5]),
    'nullable_both': ([None, 1, 2, None, 3], [3, None, 1, None]),
    'all_null_left': ([None, None], [1, 2]),
    'sparse_extremes': ([I64_MIN, 0, I64_MAX, -1], [I64_MAX, 5, I64_MIN]),
    'empty_left': ([], [1, 2]),
    'empty_right': ([1, 2], []),
    'no_overlap': ([1, 2, 3], [4, 5, 6]),
}


@pytest.mark.parametrize("flavor", FLAVORS)
@pytest.mark.parametrize("cardinality", CARDINALITY, ids=lambda c: f"lu={c[0]},ru={c[1]}")
@pytest.mark.parametrize("case", list(CASES))
def test_conforms(flavor, cardinality, case, monkeypatch):
    left_keys, right_keys = CASES[case]
    make = _join(flavor, left_keys, right_keys, *cardinality)
    _conform(make, monkeypatch)


def _as_dates(keys):
    base = date(2024, 1, 1)
    return [None if k is None else base + timedelta(days=k) for k in keys]


# Date keys reach the probe as int32 day ticks (join_probe_int32).
DATE_CASES = {
    name: (_as_dates(left), _as_dates(right))
    for name, (left, right) in CASES.items()
    if name != 'sparse_extremes'
}
DATE_CASES['extremes'] = (
    [date.min, date(1970, 1, 1), date.max, None],
    [date.max, date(1969, 12, 31), date.min],
)


@pytest.mark.parametrize("flavor", FLAVORS)
@pytest.mark.parametrize("cardinality", CARDINALITY, ids=lambda c: f"lu={c[0]},ru={c[1]}")
@pytest.mark.parametrize("case", list(DATE_CASES))
def test_date_keys_conform(flavor, cardinality, case, monkeypatch):
    left_keys, right_keys = DATE_CASES[case]
    make = _join(flavor, left_keys, right_keys, *cardinality, kind=date)
    _conform(make, monkeypatch)


@pytest.mark.parametrize("flavor", FLAVORS)
def test_randomized_against_python(flavor, monkeypatch):
    rng = random.Random(20261015)
    for _ in range(30):
        def column(n, spread):
            return [
                None if rng.random() < 0.1 else rng.randint(-spread, spread)
                for _ in range(n)
            ]
        spread = rng.choice([5, 50, 2**40])
        left_keys = column(rng.randint(0, 60), spread)
        right_keys = column(rng.randint(0, 60), spread)
        for cardinality in CARDINALITY:
            _conform(_join(flavor, left_keys, right_keys, *cardinality), monkeypatch)


# ---------------------------------------------------------------------------
# Engagement and diagnostics
# ---------------------------------------------------------------------------

def test_engages_where_numpy_declines(engaged):
    # Nullable keys, many-to-many right, sparse keys: NumPy declines all.
    _join('left_join', [None, 1, 2], [1, None], False, True)()
    _join('inner_join', [1, 2], [1, 1, 2], False, False)()
    _join('inner_join', [2**60, -2**60], [2**60], False, True)()
    assert engaged == [True, True, True]


def test_date_keys_engage_the_int32_probe(engaged):
    d = _as_dates
    _join('left_join', d([None, 1, 2]), d([1, None]), False, True, kind=date)()
    _join('inner_join', d([1, 2]), d([1, 1, 2]), False, False, kind=date)()
    assert engaged == [True, True]


def test_date_duplicate_diagnostic_names_the_date(engaged):
    make = _join('inner_join', _as_dates([1]), _as_dates([4, 9, 9, 4]),
                 False, True, kind=date)
    with pytest.raises(SerifValueError,
                       match=r"datetime\.date\(2024, 1, 10\).*appears 2 times"):
        make()
    assert engaged == [True]


def test_mixed_key_widths_decline():
    ints = Table({'k': [1, 2]}).k._storage
    ticks = Table({'k': _as_dates([1, 2])}).k._storage.tick_view()
    args = (False, True, False, False)
    assert rust_joins.probe_int64(ints, ticks, *args) is DECLINED


def test_right_duplicate_diagnostic(engaged):
    make = _join('inner_join', [1], [4, 9, 9, 4, 4], False, True)
    with pytest.raises(SerifValueError, match=r"\(9,\).*appears 2 times"):
        make()
    assert engaged == [True]


def test_left_duplicate_diagnostic(engaged):
    make = _join('inner_join', [3, 8, None, None, 8, 3], [3], True, True)
    with pytest.raises(SerifValueError, match=r"duplicate key \(8,\)"):
        make()
    assert engaged == [True]


def test_null_keys_are_not_left_duplicates(monkeypatch, engaged):
    make = _join('left_join', [None, None, 1], [1], True, True)
    _conform(make, monkeypatch)
    assert list(make().rv) == [None, None, 0]


def test_rust_take_arrays_drive_python_gather(monkeypatch, engaged):
    make = _join('full_join', [1, None, 3], [3, 4], False, True)
    expected = _all_pure(make, monkeypatch)
    monkeypatch.setattr(numpy_selection, '_USE_NUMPY', False)
    _assert_tables_identical(expected, make())
    assert engaged[-1] is True


def test_declines_non_int_keys():
    strings = Table({'k': ['a', 'b']}).k._storage
    ints = Table({'k': [1, 2]}).k._storage
    args = (False, True, False, False)
    assert rust_joins.probe_int64(strings, strings, *args) is DECLINED
    assert rust_joins.probe_int64(ints, strings, *args) is DECLINED


def test_off_switch_declines(monkeypatch):
    ints = Table({'k': [1, 2]}).k._storage
    monkeypatch.setattr(rust_joins, '_USE_RUST', False)
    assert rust_joins.probe_int64(ints, ints, False, True, False, False) is DECLINED


@pytest.mark.parametrize('kind', [int, date, datetime])
def test_native_full_keys_preserve_nulls_and_duplicates(kind, monkeypatch):
    def key(i):
        return i if kind is int else kind(2025, 1, i)

    make = _join('full_join', [key(1), None, key(1), key(3)],
                 [None, key(1), key(2), key(1), None, key(4)], False, False, kind)
    expected = _all_pure(make, monkeypatch)
    coalesce = rust_joins.coalesce
    results = []

    def record(*args):
        result = coalesce(*args)
        results.append(result)
        return result

    monkeypatch.setattr(rust_joins, 'coalesce', record)
    _assert_tables_identical(expected, make())
    assert len(results) == 1 and results[0] is not DECLINED


@pytest.mark.parametrize('flavor', FLAVORS)
def test_native_join_payloads(flavor, monkeypatch):
    left = Table({'k': [1, 1, 2, 3], 'a': [None, 3, 4, 5],
                  'b': [True, False, None, True]})
    right = Table({'k': [1, 1, 4, 1], 'x': [None, 2.5, -0.5, 1.0],
                   'd': [date(2025, 1, 2), None, date(2024, 2, 1), None]})

    def make():
        return getattr(left, flavor)(right, 'k', 'k', expect_left_unique=False,
                                     expect_right_unique=False)

    expected = _all_pure(make, monkeypatch)
    monkeypatch.setattr(numpy_selection, 'take_pad_storage', lambda *_: pytest.fail('fallback'))
    _assert_tables_identical(expected, make())


def test_vector_gather_falls_back_without_native_kernel(monkeypatch):
    from array import array
    from serif._vector import selection
    from serif._vector._rust import selection as rust_selection

    source = Vector([10, None, 30])._storage
    indices = memoryview(array('q', [2, -1, 1, 0]))
    monkeypatch.setattr(rust_selection, '_rs', object())
    monkeypatch.setattr(numpy_selection, '_USE_NUMPY', False)
    assert list(selection.take_pad_storage(source, indices)) == [30, None, None, 10]


def test_vector_gather_declines_non_native_indices():
    from array import array
    from serif._vector import selection
    from serif._vector._rust import selection as rust_selection

    source = Vector([10, 20])._storage
    for indices in (memoryview(array('i', [1, -1])),
                    memoryview(array('q', [1, 0, -1]))[::2]):
        assert rust_selection.take_pad_storage(source, indices) is DECLINED
        assert list(selection.take_pad_storage(source, indices)) == [20, None]


def test_native_take_rejects_invalid_buffers():
    from array import array
    from serif import _rust

    data = array('q', [1, 2])
    out = array('q', [0, 0])
    with pytest.raises(ValueError, match='overlapping'):
        _rust.take_int64((data, None, out), data)
    with pytest.raises(ValueError, match='bounds'):
        _rust.take_int64((data, None, data), out)
    with pytest.raises(ValueError, match='length'):
        _rust.take_int64((data, b'xx', data), out)


@pytest.mark.parametrize("flavor", FLAVORS)
@pytest.mark.parametrize("left_unique,right_unique", CARDINALITY)
def test_composite_matches_python(flavor, left_unique, right_unique, monkeypatch):
    keys = ["shop", "item", "day"]
    left = Table({"shop": [-2, 1, -2, 1], "item": [9, 8, 9, 9],
                  "day": [1, 2, 1, 2], "lv": [4, 3, 2, 1]})
    right = Table({"shop": [1, -2, 3, -2], "item": [8, 9, 7, 9],
                   "day": [1, 1, 2, 1], "rv": [5, 6, 7, 8]})

    def make():
        return getattr(left, flavor)(
            right, keys, keys, expect_left_unique=left_unique,
            expect_right_unique=right_unique,
        )

    _conform(make, monkeypatch)


@pytest.mark.parametrize("flavor", FLAVORS)
def test_composite_runs_natively_with_shared_bounds(flavor, monkeypatch):
    from serif._table import joins

    keys = ["a", "b"]
    left = Table({"a": [I64_MIN, I64_MIN + 1], "b": [0, 1]})
    right = Table({"a": [I64_MIN + 1, I64_MIN + 2], "b": [1, 2]})
    join = getattr(left, flavor)
    expected = _all_pure(lambda: join(right, keys, keys), monkeypatch)

    def unexpected(*args, **kwargs):
        pytest.fail("eligible composite join fell back to Python")

    monkeypatch.setattr(joins, "_probe_python", unexpected)
    _assert_tables_identical(expected, join(right, keys, keys))


@pytest.mark.parametrize("a,b", [
    ([I64_MIN, I64_MAX], [1, 2]),  # span overflows
    ([0, 2**32], [0, 2**32]),     # product overflows
    ([1, None], [2, 3]),
    ([1, 2], ["a", "b"]),
    ([], []),
])
def test_composite_declines_unsupported_keys(a, b):
    keys = [Vector(values)._storage for values in (a, b)]
    assert rust_joins.probe_composite(keys, keys, False, False, False, False) is DECLINED
