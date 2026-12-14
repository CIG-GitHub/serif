"""
The null doctrine (docs/null-semantics.md):

  Element-wise: unknown in, unknown out. Kleene logic for & and |.
  Numeric aggregates skip nulls; empty remainder yields an identity or None.
  all()/any() skip nulls too; with no known values (empty or all null) they
  return the identity with SerifEmptyReductionWarning unless
  warn_on_empty=False is passed.

Plus the dtype dispatch for &/|/^: Kleene logical on bool vectors,
Python bitwise on int vectors.
"""

import operator
import warnings
from datetime import date

import pytest

from serif import Vector
from serif import Table
from serif import Schema
from serif import SerifEmptyReductionWarning
from serif import SerifTypeError


# ---------------------------------------------------------------------------
# Comparisons: unknown in, unknown out
# ---------------------------------------------------------------------------

def test_comparison_propagates_null():
    assert list(Vector([1, None, 8]) > 6) == [False, None, True]


def test_comparison_result_is_nullable_bool():
    s = (Vector([1, None, 8]) > 6).schema()
    assert s.kind is bool
    assert s.nullable is True


def test_dense_comparison_stays_non_nullable():
    s = (Vector([1, 2]) > 1).schema()
    assert s.nullable is False


def test_equality_between_nullable_vectors():
    a = Vector([1, None, 3])
    b = Vector([1, 2, None])
    assert list(a == b) == [True, None, None]
    assert list(a != b) == [False, None, None]


def test_null_equals_null_is_null():
    # SQL corollary: identity of position is not equality of value.
    a = Vector([None, 1])
    b = Vector([None, 1])
    assert list(a == b) == [None, True]
    assert list(a != b) == [None, False]


def test_not_equal_propagates_null():
    assert list(Vector([1, None]) != 1) == [False, None]


@pytest.mark.parametrize("comparison, alternative", [
    (operator.eq, 'v.is_na()'),
    (operator.ne, '~v.is_na()'),
])
@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize("data, dtype", [
    ([1, None, 3], Schema(int, True)),
    ([1, 3], int),
    ([None, None], Schema(int, True)),
    ([], int),
    ([], None),
    ([None], None),
    (['a', None], Schema(str, True)),
    ([True, None], Schema(bool, True)),
    ([date(2024, 1, 2), None], Schema(date, True)),
    ([1, 'a', None], Schema(object, True)),
])
def test_compare_to_none_scalar_raises(
    comparison, alternative, reverse, data, dtype,
):
    v = Vector(data, dtype=dtype)
    with pytest.raises(SerifTypeError, match='scalar None') as error:
        comparison(None, v) if reverse else comparison(v, None)
    assert alternative in str(error.value)


def test_is_na_mask_is_total():
    v = Vector([1, None, 3])
    result = v.is_na()
    assert list(result) == [False, True, False]
    assert list(~result) == [True, False, True]
    schema = result.schema()
    assert schema.kind is bool
    assert schema.nullable is False


@pytest.mark.parametrize("comparison, expected", [
    (operator.eq, [True, None, False]),
    (operator.ne, [False, None, True]),
])
def test_plucked_null_scalar_raises(comparison, expected):
    # Extracting a null must not turn value equality into missingness.
    v = Vector([1, None, 3])
    w = Vector([1, None, 4])
    assert list(comparison(v, w)) == expected
    assert w[1] is None
    with pytest.raises(SerifTypeError, match='is_na'):
        comparison(v, w[1])


@pytest.mark.parametrize("comparison", [operator.eq, operator.ne])
@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize("data", [['b', None], ['b'], [None], []])
def test_categorical_compare_to_none_raises(comparison, reverse, data):
    c = Vector(data, dtype=Schema(str, True)).categorize(['a', 'b'])
    with pytest.raises(SerifTypeError, match='is_na'):
        comparison(None, c) if reverse else comparison(c, None)


def test_categorical_missingness_and_vector_comparison():
    c = Vector(['b', None]).categorize(['a', 'b'])
    other = Vector(['a', None]).categorize(['a', 'b'])
    assert list(c.is_na()) == [False, True]
    assert list(~c.is_na()) == [True, False]
    assert list(c == other) == [False, None]
    assert list(c != other) == [True, None]


@pytest.mark.parametrize("comparison", [operator.eq, operator.ne])
@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize("data", [{'x': [1, None]}, {'x': []}, {}])
def test_table_compare_to_none_raises(comparison, reverse, data):
    t = Table(data)
    with pytest.raises(SerifTypeError, match='is_na'):
        comparison(None, t) if reverse else comparison(t, None)


def test_comparison_count_counts_known():
    # Doctrine synergy: count() skips the unknowns the comparison reported.
    assert (Vector([1, None, 8]) > 6).count() == 2


def test_date_comparison_propagates_null():
    v = Vector([date(2024, 1, 2), None])
    assert list(v > date(2024, 1, 1)) == [True, None]


def test_categorical_comparison_propagates_null():
    c = Vector(['b', None]).categorize(['a', 'b'])
    assert list(c == 'b') == [True, None]


def test_categorical_unknown_value_equality_propagates_null():
    c = Vector(['b', None]).categorize(['a', 'b'])
    assert list(c == 'zebra') == [False, None]
    assert list(c != 'zebra') == [True, None]


# ---------------------------------------------------------------------------
# Kleene logic for & | ^ on bool vectors
# ---------------------------------------------------------------------------

A = [True, True, True, False, False, False, None, None, None]
B = [True, False, None, True, False, None, True, False, None]


def test_kleene_and_full_table():
    assert list(Vector(A) & Vector(B)) == [
        True, False, None,
        False, False, False,
        None, False, None,
    ]


def test_kleene_or_full_table():
    assert list(Vector(A) | Vector(B)) == [
        True, True, True,
        True, False, None,
        True, None, None,
    ]


def test_xor_propagates_null():
    assert list(Vector(A) ^ Vector(B)) == [
        False, True, None,
        True, False, None,
        None, None, None,
    ]


def test_kleene_and_scalar_false_settles():
    assert list(Vector([True, None]) & False) == [False, False]


def test_kleene_or_scalar_true_settles():
    assert list(Vector([False, None]) | True) == [True, True]


def test_invert_propagates_null():
    result = ~Vector([True, None, False])
    assert list(result) == [False, None, True]
    assert result.schema().nullable is True


def test_invert_dense_bool_unchanged():
    assert list(~Vector([True, False])) == [False, True]


# ---------------------------------------------------------------------------
# & | ^ on int vectors are Python bitwise
# ---------------------------------------------------------------------------

def test_int_and_is_bitwise():
    result = Vector([3, 6]) & 1
    assert list(result) == [1, 0]
    assert result.schema().kind is int


def test_int_or_is_bitwise():
    assert list(Vector([1]) | 2) == [3]


def test_int_xor_is_bitwise():
    assert list(Vector([3]) ^ 1) == [2]


def test_int_bitwise_scalar_left():
    assert list(1 & Vector([3, 6])) == [1, 0]


def test_int_bitwise_propagates_null():
    assert list(Vector([3, None]) & 1) == [1, None]


# ---------------------------------------------------------------------------
# Filtering: null mask entries exclude (SQL WHERE)
# ---------------------------------------------------------------------------

def test_filter_excludes_null_rows():
    v = Vector([1, None, 8])
    assert list(v[v > 6]) == [8]


def test_complement_filter_also_excludes_null_rows():
    # The honesty property: neither half claims the unknown rows.
    v = Vector([1, None, 8])
    assert list(v[~(v > 6)]) == [1]


def test_is_na_claims_the_unknowns():
    v = Vector([1, None, 8])
    assert list(v[v.is_na()]) == [None]


def test_table_filter_with_nullable_mask():
    from serif import Table
    t = Table({'x': [1, None, 8], 'y': ['a', 'b', 'c']})
    result = t[t.x > 6]
    assert list(result.y) == ['c']


def test_masked_assignment_skips_null_entries():
    v = Vector([1, None, 8])
    v[v > 6] = 99
    assert list(v) == [1, None, 99]


# ---------------------------------------------------------------------------
# Aggregates: skip nulls; empty remainder → identity or None
# ---------------------------------------------------------------------------

def test_aggregates_skip_nulls():
    v = Vector([1, None, 3])
    assert v.sum() == 4
    assert v.count() == 2
    assert v.mean() == 2
    assert v.max() == 3
    assert v.min() == 1


@pytest.mark.parametrize("agg,expected", [
    ('sum', 0), ('count', 0),
    ('max', None), ('min', None), ('mean', None), ('stdev', None),
])
def test_all_null_aggregate_identity_rule(agg, expected):
    result = getattr(Vector([None, None]), agg)()
    if expected is None:
        assert result is None
    else:
        assert result == expected


def test_untyped_empty_sum_is_int_zero():
    # Vector([]) has no schema; sum must still return its identity.
    assert Vector([]).sum() == 0
    assert type(Vector([]).sum()) is int
    assert list(Table({'a': []}).sum()) == [0]


def test_float_sum_identity_preserves_dtype():
    empty = Vector([1.0])[:0]
    all_null = Vector([1.0, None])[1:]

    assert empty.sum() == 0.0
    assert type(empty.sum()) is float
    assert all_null.sum() == 0.0
    assert type(all_null.sum()) is float


@pytest.mark.parametrize("data, all_result, any_result", [
    ([True, True], True, True),
    ([True, False], False, True),
    ([True, None], True, True),
    ([False, True], False, True),
    ([False, False], False, False),
    ([False, None], False, False),
    ([None, True], True, True),
    ([None, False], False, False),
    ([True, False, None], False, True),
    ([None, True, False], False, True),
])
def test_verdicts_reduce_known_values(data, all_result, any_result):
    # Reductions discard nulls, exactly as sum() does; only element-wise
    # operations carry unknowns forward.
    with warnings.catch_warnings():
        warnings.simplefilter('error', SerifEmptyReductionWarning)
        v = Vector(data)
        assert v.all() is all_result
        assert v.any() is any_result


@pytest.mark.parametrize("data, all_result, any_result", [
    ([1, 2], True, True),
    ([0, 0], False, False),
    ([1, None], True, True),
    ([None, 0], False, False),
    (['', None], False, False),
    ([None, 'yes'], True, True),
])
def test_verdicts_preserve_known_value_truthiness(data, all_result, any_result):
    v = Vector(data)
    assert v.all() is all_result
    assert v.any() is any_result


def test_elementwise_is_kleene_but_reduction_skips():
    v = Vector([True, None])
    assert list(v & Vector([None, False])) == [None, False]
    assert v.all() is True


@pytest.mark.parametrize("data", [
    [], [None], [None, None], [True], [False], [True, None], [False, None],
    [True, False, None],
])
def test_all_any_duality_holds(data):
    v = Vector(data, dtype=Schema(bool, True))
    with warnings.catch_warnings():
        warnings.simplefilter('ignore', SerifEmptyReductionWarning)
        assert v.all() is (not (~v).any())


@pytest.mark.parametrize("data, strict, enters", [
    ([6, 7], True, True),
    ([6, 4], False, False),
    ([6, None], False, False),
    ([None, None], False, False),
])
def test_fillna_false_is_the_strict_all(data, strict, enters):
    # A null counts against the verdict once it is filled with False.
    result = (Vector(data) > 5).fillna(False).all()
    assert result is strict
    entered = False
    if result:
        entered = True
    assert entered is enters


def test_known_values_verdict_ignores_nulls_in_if():
    assert (Vector([6, None]) > 5).all() is True


# ---------------------------------------------------------------------------
# No known values: the identity, with a warning
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("data", [[], [None], [None, None]])
@pytest.mark.parametrize("method, identity", [('all', True), ('any', False)])
def test_no_known_values_warns_identity(data, method, identity):
    # Python semantics: all([]) is True, any([]) is False -- plus a warning,
    # because a verdict from no evidence might not be what you meant. An
    # all-null vector has no evidence either, so it warns the same way.
    v = Vector(data, dtype=Schema(bool, True))
    with pytest.warns(SerifEmptyReductionWarning):
        assert getattr(v, method)() is identity


@pytest.mark.parametrize("data", [[], [None, None]])
@pytest.mark.parametrize("method, identity", [('all', True), ('any', False)])
def test_warn_on_empty_false_silences(data, method, identity):
    with warnings.catch_warnings():
        warnings.simplefilter("error", SerifEmptyReductionWarning)
        result = getattr(Vector(data), method)(warn_on_empty=False)
    assert result is identity


def test_warn_on_empty_does_not_change_known_results():
    with warnings.catch_warnings():
        warnings.simplefilter('error', SerifEmptyReductionWarning)
        for warn_on_empty in (True, False):
            assert Vector([False, None]).all(warn_on_empty=warn_on_empty) is False
            assert Vector([True, None]).any(warn_on_empty=warn_on_empty) is True
            assert Vector([True, None]).all(warn_on_empty=warn_on_empty) is True
            assert Vector([False, None]).any(warn_on_empty=warn_on_empty) is False


def test_decisive_value_settles_among_nulls():
    with warnings.catch_warnings():
        warnings.simplefilter("error", SerifEmptyReductionWarning)
        assert Vector([None, False, None]).all() is False
        assert Vector([None, True, None]).any() is True


@pytest.mark.parametrize("bad", [None, 'yes', 1, 0, 1.0])
def test_warn_on_empty_rejects_non_bool(bad):
    # Identity check, not truthiness: warn_on_empty=0 is a bug, not a False.
    with pytest.raises(SerifTypeError, match='warn_on_empty'):
        Vector([True]).all(warn_on_empty=bad)
    with pytest.raises(SerifTypeError, match='warn_on_empty'):
        Vector([True]).any(warn_on_empty=bad)


def test_no_verdict_warning_teaches():
    with pytest.warns(SerifEmptyReductionWarning, match='warn_on_empty=False'):
        Vector([]).all()
    with pytest.warns(SerifEmptyReductionWarning, match='empty vector'):
        Vector([]).any()
    with pytest.warns(SerifEmptyReductionWarning, match='2 values, all null'):
        Vector([None, None]).any()


def test_warning_escalates_to_error_via_filter():
    # A raise is one filter away for anyone who wants it.
    with warnings.catch_warnings():
        warnings.simplefilter("error", SerifEmptyReductionWarning)
        with pytest.raises(SerifEmptyReductionWarning):
            Vector([]).any()
        with pytest.raises(SerifEmptyReductionWarning):
            Vector([None]).all()
