"""Public diagnostics for argument type mismatches."""

from io import StringIO

import pytest

from serif import SerifTypeError, SerifValueError, Table, Vector, read_csv, read_parquet


class Unprintable:
    def __repr__(self):
        raise AssertionError("Diagnostics must not render user data")


DIRECTION = "Use True for descending or False for ascending."
SCALAR = "reverse to be a boolean, a list of booleans or a tuple of booleans"
PER_KEY = "one boolean per sort key in reverse"


@pytest.mark.parametrize(
    "options, rule, received, hint",
    [
        ({"reverse": 1}, SCALAR, "1 (int)", DIRECTION),
        ({"reverse": Unprintable()}, SCALAR, "Unprintable", DIRECTION),
        ({"reverse": [True, 1]}, PER_KEY, "1 (int) at zero-based index 1", DIRECTION),
        ({"reverse": (0, False)}, PER_KEY, "0 (int) at zero-based index 0", DIRECTION),
        (
            {"na_last": 0}, "na_last to be a boolean", "0 (int)",
            "Use True to put missing values last or False to put them first.",
        ),
    ],
)
def test_sort_flag_diagnostics(options, rule, received, hint):
    table = Table({"a": [1, 1], "b": [2, 1]})
    with pytest.raises(SerifTypeError) as error:
        table.sort_by(["a", "b"], **options)
    assert str(error.value).splitlines() == [
        f"Table.sort_by() expected {rule}.",
        f"Received {received}.",
        hint,
    ]


def test_sort_accepts_boolean_flags():
    table = Table({"a": [1, 1], "b": [2, 1]})
    result = table.sort_by(["a", "b"], reverse=[True, False], na_last=False)
    assert list(result.b) == [1, 2]


def check_message(error, operation, rule, actual, hint):
    expected, received, recovery = str(error.value).splitlines()
    assert expected.startswith(f"{operation} expected ")
    assert rule in expected
    assert received.startswith("Received ")
    assert actual in received
    assert hint in recovery


@pytest.mark.parametrize("flag", ["reverse", "na_last"])
def test_sort_flags_across_storage(flag):
    v = Vector(["a", "b"])
    for obj, operation in [(v, "Vector"), (v.categorize(["a", "b"]), "Vector"),
                           (Table({"x": v}), "Table")]:
        args = ("x",) if operation == "Table" else ()
        with pytest.raises(SerifTypeError) as error:
            obj.sort_by(*args, **{flag: 1})
        hint = "descending" if flag == "reverse" else "missing values last"
        check_message(error, operation + ".sort_by()", flag, "1 (int)", hint)


def test_construction_and_naming():
    with pytest.raises(SerifValueError) as error:
        Table({"x": [1], "y": [1, 2]})
    check_message(error, "Table()", "same length", "[1, 2]", "per row")
    with pytest.raises(SerifTypeError) as error:
        Table({"x": [1]}).rename_columns({True: "y"})
    check_message(error, "Table.rename_columns()", "column name", "True (bool)", "column_names()")


def test_dtype_error_does_not_render_cells():
    with pytest.raises(SerifTypeError) as error:
        Vector([Unprintable()], dtype=int)
    check_message(error, "Vector storage", "column<int>", "Unprintable", "schema")


@pytest.mark.parametrize("mask", [[True], Vector([True])])
def test_mask_errors_identify_target_and_lengths(mask):
    for obj, kind in [(Vector([1, 2]), "Vector"), (Table({"x": [1, 2]}), "Table")]:
        with pytest.raises(SerifValueError) as error:
            obj[mask]
        check_message(error, kind + " indexing", "boolean", "length 1, expected 2", "mask")
        with pytest.raises(SerifValueError) as error:
            obj[mask] = 3
        check_message(error, kind + " assignment", "boolean", "length 1, expected 2", "mask")


@pytest.mark.parametrize("key", [[True, True], slice(None), [0, 1]])
def test_assignment_reports_sizes_before_writing(key):
    vector = Vector([1, 2])
    with pytest.raises(SerifValueError) as error:
        vector[key] = [3]
    check_message(error, "Vector assignment", "value", "length 1 for a selection of size 2", "scalar")
    assert list(vector) == [1, 2]


@pytest.mark.parametrize("method", ["aggregate", "window"])
def test_aggregation_identifies_invalid_reduction(method):
    table = Table({"x": [1, 2]})
    with pytest.raises(SerifTypeError) as error:
        getattr(table, method)("x", {"total": table.x.sum()})
    check_message(error, f"Table.{method}()", "aggregations['total']", "int", "without parentheses")


@pytest.mark.parametrize("method", ["inner_join", "left_join", "full_join"])
def test_join_identifies_operation_and_side(method):
    table = Table({"x": [1], "y": [2]})
    join = getattr(table, method)
    with pytest.raises(SerifValueError) as error:
        join(table, "x", ("x",))
    check_message(error, f"Table.{method}()", "right_on", "tuple", "list")
    with pytest.raises(SerifValueError) as error:
        join(table, ["x", "y"], "x")
    check_message(error, f"Table.{method}()", "same length", "2 on the left and 1 on the right", "order")
    with pytest.raises(SerifTypeError) as error:
        join(table, "x", "x", expect_right_unique=1)
    check_message(error, f"Table.{method}()", "expect_right_unique", "1 (int)", "unique right")


@pytest.mark.parametrize("flag, hint", [("infer", "text"), ("has_header", "first row")])
def test_csv_options_before_reading(flag, hint):
    stream = StringIO("a,b\n1,2\n")
    with pytest.raises(SerifTypeError) as error:
        read_csv(stream, **{flag: 1})
    check_message(error, "read_csv()", flag, "1 (int)", hint)
    assert stream.tell() == 0


def test_missing_value_fallback_dimensions():
    v = Vector([1, None])
    with pytest.raises(SerifValueError) as error:
        v.coalesce(Vector([3]))
    check_message(error, "Vector.coalesce()", "length 2", "argument 1 with length 1", "position")
    with pytest.raises(SerifValueError) as error:
        Table({"x": v}).coalesce(Table({"x": [3]}))
    check_message(error, "Table.coalesce()", "shape (2, 1)", "argument 1 with shape (1, 1)", "position")


def test_parquet_open_failure_preserves_cause(tmp_path):
    path = str(tmp_path / "absent.parquet")
    with pytest.raises(SerifValueError) as error:
        read_parquet(path)
    check_message(error, "read_parquet()", "readable", "FileNotFoundError", "permissions")
    assert path in str(error.value)
    assert isinstance(error.value.__cause__, FileNotFoundError)


def test_sort_key_and_direction_counts():
    table = Table({"a": [1, 2], "b": [2, 1]})
    with pytest.raises(SerifValueError) as error:
        table.sort_by([])
    check_message(error, "Table.sort_by()", "sort key", "empty sequence", "column name")
    with pytest.raises(SerifValueError) as error:
        table.sort_by(["a", "b"], reverse=[True])
    check_message(error, "Table.sort_by()", "per sort key", "flag count of 1 for a key count of 2", "one boolean")
