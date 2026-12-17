"""Selectors and flags must have one meaning before execution starts."""
from contextlib import nullcontext

import pytest

from serif import SerifTypeError, SerifValueError, Table, Vector


def sample():
    return Table({"Unit Price": [1, 2], "qty": [3, 4]})


@pytest.mark.parametrize("batch", [False, True])
@pytest.mark.parametrize("targets", [
    ["qty", "qty"], ["Unit Price", "unit_price"], [0, -2],
    ["qty", -1], ["qty", "qty__1"],
])
def test_columns_must_be_distinct_after_resolution(batch, targets):
    t = sample()
    before = t.to_dict()
    with t.batch() if batch else nullcontext():
        with pytest.raises(SerifValueError, match="column"):
            t[:, targets] = [[5, 6], [7, 8]]
        with pytest.raises(SerifValueError, match="column"):
            t[0, targets] = 9
        assert t.to_dict() == before


@pytest.mark.parametrize("key", [[1, -1], (0, -2), Vector([0, 0])])
def test_repeated_positions_rejected_for_scalar_and_sequence_writes(key):
    v = Vector([1, 2])
    with pytest.raises(SerifValueError, match="position"):
        v[key] = [3, 4]
    with pytest.raises(SerifValueError, match="position"):
        v[key] = 3
    assert list(v) == [1, 2]
    t = sample()
    before = t.to_dict()
    with t.batch():
        with pytest.raises(SerifValueError, match="row"):
            t[key, :] = 7
    assert t.to_dict() == before


def test_rename_resolves_destinations_against_original_layout():
    t = sample()
    for mapping in ({"qty": "a", 1: "b"}, {0: "a", "unit_price": "a"}):
        with pytest.raises(SerifValueError, match="column"):
            t.rename_columns(mapping)
    assert t.column_names() == ["Unit Price", "qty"]
    assert t.rename_columns({0: "qty", 1: "Unit Price"}).column_names() == [
        "qty", "Unit Price"
    ]


def test_repeated_reads_and_separate_writes_are_valid():
    v = Vector([1, 2])
    assert list(v[[1, -1]]) == [2, 2]
    t = sample()
    with pytest.warns(UserWarning, match="Duplicate"):
        repeated = t[["qty", "qty"]]
    assert list(repeated[0]) == [3, 3]
    with t.batch():
        t[0, "qty"] = 5
        t[0, "qty"] = 6
    assert t.qty[0] == 6


@pytest.mark.parametrize("idx", [True, False, slice(True, None),
                                 slice(None, False), slice(None, None, True)])
def test_booleans_cannot_address_positions(idx):
    t = sample()
    v = Vector([1, 2])
    cat = Vector(["a", "b"]).categorize(["a", "b"])
    for source in (v, cat, t, t[0]):
        with pytest.raises(SerifTypeError):
            _ = source[idx]
    for source in (v, t):
        with pytest.raises(SerifTypeError):
            source[idx] = 8
    with pytest.raises(SerifTypeError):
        _ = t[:, idx]
    with pytest.raises(SerifTypeError):
        t[:, idx] = 7
    with pytest.raises(SerifTypeError):
        t.cols(idx)
    assert t.to_dict() == sample().to_dict()
    assert list(v) == [1, 2]


def test_deferred_position_checks_do_not_read_columns(tmp_path):
    t = sample()
    path = str(tmp_path / "positions.parquet")
    t.to_parquet(path)
    for q in (t[t.qty > 3], Table.from_parquet(path)):
        with pytest.raises(SerifTypeError):
            q.cols(False)
        assert not q._gathered


@pytest.mark.parametrize("key", [[True, 0], [0, False], (True, False)])
def test_ambiguous_position_collections_never_write(key):
    v = Vector([1, 2])
    with pytest.raises(SerifTypeError):
        v[key] = 8
    assert list(v) == [1, 2]
    v[[True, False]] = 9
    assert list(v) == [9, 2]


def test_batch_multicolumn_write_snapshots_its_own_mask():
    t = Table({"pick": [True, False], "done": [True, True]})
    with t.batch():
        t[t.pick, ["pick", "done"]] = False
    assert t.to_dict() == {"pick": [False, False], "done": [False, True]}


def test_batch_swap_reads_original_columns():
    t = sample()
    with t.batch():
        t[:, :] = [t.qty, t.unit_price]
    assert t.to_dict() == {"Unit Price": [3, 4], "qty": [1, 2]}


@pytest.mark.parametrize("bad", ["False", 1, 0, None, object()])
@pytest.mark.parametrize("empty", [False, True])
def test_sort_and_join_flags_are_booleans_even_for_empty_inputs(bad, empty):
    t = sample()
    if empty:
        t = t[:0]
    cat = Vector(["a", "b"]).categorize(["a", "b"])
    for key in ("reverse", "na_last"):
        for v in (t.qty, cat):
            with pytest.raises(SerifTypeError, match=key):
                v.sort_by(**{key: bad})
        with pytest.raises(SerifTypeError, match=key):
            t.sort_by("qty", **{key: bad})
    with pytest.raises(SerifTypeError, match="reverse"):
        t.sort_by(["qty", "unit_price"], reverse=[True, bad])
    for method in (t.inner_join, t.left_join, t.full_join):
        for key in ("expect_left_unique", "expect_right_unique"):
            with pytest.raises(SerifTypeError, match=key):
                method(t, "qty", "qty", **{key: bad})


def test_cols_cannot_silently_expand_an_invalid_selector():
    t = sample()
    for key in ("qty", [True], [0], 1.5):
        with pytest.raises(SerifTypeError, match="cols"):
            t.cols(key)
    assert len(t.cols()) == 2


def test_untyped_empty_selector_requires_an_explicit_kind():
    for obj in (sample(), Vector([1, 2])):
        with pytest.raises(SerifTypeError, match="dtype"):
            _ = obj[Vector([])]
        with pytest.raises(SerifTypeError, match="dtype"):
            obj[Vector([])] = 8
        assert len(obj[Vector([], dtype=int)]) == 0


def test_batch_assignment_keeps_original_index_vector_order():
    t = Table({"i": [1, 0], "y": [1, 2]})
    with t.batch():
        t[t.i, ["i", "y"]] = [[1, 0], [3, 4]]
    assert t.to_dict() == {"i": [0, 1], "y": [4, 3]}


def test_empty_selection_still_checks_repeated_column_targets():
    t = sample()[:0]
    with pytest.raises(SerifValueError, match="column"):
        t[:, [0, -2]] = 1
    assert t.shape == (0, 2)
