"""Implicit storage promotion must preserve the mathematical integer."""
from enum import IntEnum
from io import StringIO

import pytest

from serif import Schema, SerifValueError, Table, Vector
from serif.io.csv import read_csv


ODD = 2**53 + 1


@pytest.mark.parametrize("kind", [float, complex])
@pytest.mark.parametrize("number", [ODD, -ODD, 2**63 - 1, 2**1024, 10**5000],
                         ids=["positive", "negative", "int64", "overflow", "huge"])
def test_lossy_promotion_is_rejected_in_either_order(kind, number):
    for values in ([number, kind(1)], [kind(1), number], [None, number, kind(1)]):
        with pytest.raises(SerifValueError, match="exactly"):
            Vector(iter(values))
    with pytest.raises(SerifValueError, match="exactly"):
        Vector([number], dtype=kind)


@pytest.mark.parametrize("kind", [float, complex])
def test_exact_promotion_is_about_value_not_magnitude(kind):
    for n in (2**53 - 1, 2**53, 2**53 + 2, -2**60, 2**1000):
        v = Vector([n, kind(1)])
        assert type(v[0]) is kind
        assert v[0] == n
        assert Vector([n], dtype=kind)[0] == n
    assert Vector([ODD]).cast(kind)[0] == kind(ODD)
    assert Vector([ODD]).cast(kind)[0] != ODD


def test_integer_subclasses_follow_inferred_integer_rules():
    class Identifier(IntEnum):
        LARGE = ODD

    for values in ([Identifier.LARGE, 1.5], [None, Identifier.LARGE, 1.5],
                   [Identifier.LARGE, 1j]):
        with pytest.raises(SerifValueError, match="exactly"):
            Vector(values)


def test_final_object_schema_preserves_integer():
    for values in ([ODD, 1.5, "x"], ["x", 1.5, ODD]):
        v = Vector(values)
        assert v.schema().kind is object
        assert list(v) == values
    assert list(Vector([ODD, 1.5], dtype=object)) == [ODD, 1.5]


@pytest.mark.parametrize("key", [1, slice(1, 2), Vector([False, True])])
def test_retained_lane_checked_before_assignment(key):
    v = Vector([ODD, 1], name="id")
    with pytest.raises(SerifValueError, match="exactly"):
        v[key] = 1.5
    assert (list(v), v.schema(), v.vector_name) == ([ODD, 1], Schema(int, False), "id")
    v[0] = 1.5
    assert list(v) == [1.5, 1.0]


@pytest.mark.parametrize("kind", [float, complex])
def test_incoming_and_retained_integers(kind):
    v = Vector([kind(1), None])
    with pytest.raises(SerifValueError):
        v[1] = ODD
    with pytest.raises(SerifValueError):
        v.fillna(ODD)
    with pytest.raises(SerifValueError):
        v.copy([ODD])
    assert list(v) == [kind(1), None]
    ids = Vector([ODD, None])
    with pytest.raises(SerifValueError):
        ids.fillna(kind(1))
    with pytest.raises(SerifValueError):
        ids._promote(kind)
    assert list(ids) == [ODD, None]
    assert ids.schema() == Schema(int, True)


def test_table_and_batch_writes_check_before_mutating():
    t = Table({"x": [ODD, 1], "y": [2., 3.]})
    with pytest.raises(SerifValueError):
        t[1, "x"] = 0.5
    with t.batch():
        with pytest.raises(SerifValueError):
            t[1, "x"] = 0.5
        with pytest.raises(SerifValueError):
            t.y[:] = [0., ODD]
    assert t.to_dict() == {"x": [ODD, 1], "y": [2., 3.]}
    assert t.x.schema() == Schema(int, False)


def test_only_selected_coalesce_values_must_fit():
    with pytest.raises(SerifValueError):
        Vector([ODD, None]).coalesce(Vector([0., 1.]))
    assert list(Vector([0., None]).coalesce(Vector([ODD, 1]))) == [0., 1.]


def test_multicolumn_failure_does_not_commit_an_earlier_write():
    t = Table({"x": [1, 2], "y": [ODD, 3]})
    with pytest.raises(SerifValueError):
        t[1, :] = [9, 1.5]
    assert t.to_dict() == {"x": [1, 2], "y": [ODD, 3]}


def test_csv_transpose_and_column_append():
    with pytest.raises(SerifValueError):
        read_csv(StringIO(f"x\n{ODD}\n0.5\n"))
    t = Table({"id": [ODD], "amount": [0.5]})
    with pytest.raises(SerifValueError):
        t.T
    with pytest.raises(SerifValueError):
        Table({"x": [1, 2]}) >> {"mixed": [ODD, 0.5]}
    assert (t >> {"extra": [1.5]}).id[0] == ODD
