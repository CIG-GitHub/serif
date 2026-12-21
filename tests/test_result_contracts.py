"""A result must retain its row count, requested labels and positional values."""
from io import StringIO

import pytest

from serif.io import _parquet_format as fmt
from serif import Schema, SerifValueError, Table, Vector
from serif.io import parquet
from serif.io.csv import read_csv


@pytest.mark.parametrize("operation", [
    lambda t: t[:, :0],
    lambda t: t[()],
    lambda t: t[t.x > 0][()],
    lambda t: t.drop("x", "y"),
    lambda t: t[:0].T,
    lambda t: Table([[], []]),
    lambda t: Table() << [],
    lambda t: t.aggregate(),
    lambda t: t.window([]),
    lambda t: read_csv(StringIO("\n\n")),
])
def test_positive_row_count_cannot_disappear(operation):
    t = Table({"x": [1, 2], "y": [3, 4]})
    with pytest.raises(SerifValueError, match="zero columns"):
        operation(t)
    assert t.shape == (2, 2)


def test_zero_rows_and_zero_columns_are_representable():
    t = Table({"x": [1, 2]})
    assert t[:0].shape == (0, 1)
    assert t[:0, :0].shape == (0, 0)
    assert t[t.x > 2][()].shape == (0, 0)
    assert t[:0].drop("x").shape == (0, 0)
    assert Table().T.shape == (0, 0)
    assert t.T.T.shape == t.shape


def test_parquet_zero_column_rows_cannot_disappear(tmp_path):
    root = fmt._enc_schema_element(
        "schema", None, None, fmt._REP_REQUIRED, num_children=0
    )
    group = fmt._enc_row_group([], 0, 2)
    footer = fmt._enc_file_metadata([root], [group], 2)
    path = tmp_path / "no_columns.parquet"
    path.write_bytes(b"PAR1" + footer + len(footer).to_bytes(4, "little") + b"PAR1")
    for reader in (Table.from_parquet, parquet._read_parquet_eager):
        with pytest.raises(SerifValueError, match="zero columns"):
            reader(str(path))


@pytest.mark.parametrize("method", ["aggregate", "window"])
@pytest.mark.parametrize("empty", [True, False])
def test_reject_collisions_before_callbacks(method, empty):
    t = Table({"x": [1, 1], "y": [3, 4]})
    if empty:
        t = t[:0]
    def unexpected(group):
        pytest.fail("a name conflict must be detected before evaluation")
    with pytest.raises(SerifValueError, match="x"):
        getattr(t, method)("x", {"x2": unexpected, "x": len})
    with pytest.raises(SerifValueError, match="x"):
        getattr(t, method)(["x", t.x], {"n": len})


def test_block_outputs_are_checked_after_prefix_expansion():
    t = Table({"g": [1], "x": [3], "y": [4]})
    with pytest.raises(SerifValueError, match="last_x"):
        t.aggregate("g", {"last_": t["x", "y"].last, "last_x": len})
    with pytest.raises(SerifValueError, match="g"):
        t.aggregate("g", {"": t["g", "x"].first})


def test_two_aggregation_specs_cannot_overwrite_each_other():
    t = Table({"x": [1]})
    with pytest.raises(SerifValueError, match="aggregations"):
        t.aggregate({"a": len}, aggregations={"b": len})


@pytest.mark.parametrize("method", ["aggregate", "window"])
def test_unnamed_keys_leave_explicit_output_names_alone(method):
    t = Table({"x": [1, 2], "y": [3, 4]})
    result = getattr(t, method)([t.x + 1, t.y + 1], {"key": len, "key2": t.y.sum})
    assert result.column_names() == ["key3", "key4", "key", "key2"]
    assert list(result.key) == [1, 1]
    assert list(result.key2) == [3, 4]

    result = getattr(t, method)([t.x + 1], {"Key": len, "key2!": t.y.sum})
    assert result.column_names() == ["key3", "Key", "key2!"]
    assert list(result.key3) == [2, 3]


@pytest.mark.parametrize("method", ["aggregate", "window"])
@pytest.mark.parametrize("empty", [True, False])
def test_positional_schema_and_object_group_keys_survive(method, empty):
    t = Table({"g": Vector([1, 1], dtype=object), "x": [None, 3]})
    if empty:
        t = t[:0]
    result = getattr(t, method)("g", {"start": t.x.first, "end": t.x.last})
    assert result.g.schema() == Schema(object, False)
    assert result.start.schema() == result.end.schema() == Schema(int, True)
    n = 0 if empty else (1 if method == "aggregate" else 2)
    assert list(result.start) == [None] * n
    assert list(result.end) == [3] * n


def test_last_block_keeps_a_missing_value_from_the_last_record():
    t = Table({"g": [1, 1], "day": [2, 1], "price": [None, 99]}).sort_by("day")
    r = t.aggregate("g", {"last_": t["day", "price"].last})
    assert list(r[0]) == [1, 2, None]
    assert r.last_price.schema() == Schema(int, True)
    assert t.price.dropna().last() == 99


def test_whole_empty_group_has_a_nullable_positional_result():
    t = Table({"x": Vector([], dtype=int)})
    r = t.aggregate({"edge": t.x.last})
    assert r.shape == (1, 1)
    assert r.edge.schema() == Schema(int, True)
    assert r.edge[0] is None


def test_object_pick_does_not_infer_a_lossy_intermediate_group():
    n = 2**53 + 1
    t = Table({"g": [1, 1], "v": Vector([n, 1.5], dtype=object)})
    r = t.aggregate("g", {"edge": t.v.first})
    assert r.edge.schema() == Schema(object, False)
    assert r.edge[0] == n


def test_window_key_is_a_snapshot_inside_a_batch():
    t = Table({"g": [1, 1]})
    with t.batch():
        result = t.window("g", {"n": len})
        t.g[0] = 2
    assert list(result.g) == [1, 1]
