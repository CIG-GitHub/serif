"""A spelling must identify one column before it can read or write data."""
import warnings

import pytest

from serif import SerifKeyError, Table, Vector


def collision(*names):
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", UserWarning)
        return Table([Vector([i + 1, i + 2], name=name)
                      for i, name in enumerate(names)])


@pytest.mark.parametrize("names, alias", [
    (("x", "x"), "x"),
    (("Price ($)", "price"), "price"),
    (("price", "Price ($)"), "price"),
    (("Code", "CODE"), "code"),
    (("sum", "Sum!"), "sum_"),
    (("class", "Class!"), "class_"),
    (("a__2", "A__2"), "a__2_"),
])
def test_all_colliding_accessors_are_indexed(names, alias):
    t = collision(*names)
    q = t[Vector([True, False])]
    for source in (t, t[0], q):
        for spelling in (alias, alias.upper()):
            with pytest.raises(SerifKeyError, match="ambiguous") as err:
                getattr(source, spelling)
            assert "0" in str(err.value) and "1" in str(err.value)
            with pytest.raises(SerifKeyError, match="ambiguous"):
                source[spelling]
        for i in (0, 1):
            key = f"{alias.rstrip('_')}__{i}"
            if source is t or source is q:
                assert getattr(source, key) is source.cols(i)
                assert source[key] is source.cols(i)
            else:
                assert getattr(source, key) == source[key] == i + 1
    assert q._mat is None
    assert alias not in dir(t)
    for i in (0, 1):
        key = f"{alias.rstrip('_')}__{i}"
        assert key in dir(t)
        assert "." + key in repr(t._)
        assert "." + key in repr(t)


def test_three_way_collision_reports_all_original_labels_and_positions():
    t = collision("A!", "b", "a", "A")
    with pytest.raises(SerifKeyError) as err:
        t["a"]
    for fragment in ("A!", "'a'", "'A'", "0", "2", "3", "cols"):
        assert fragment in err.value.args[0]
    assert t["A!"] is t.cols(0)
    assert t.a__3 is t.cols(3)


@pytest.mark.parametrize("action", [
    lambda t: t[0, "x"], lambda t: t[["ok", "x"]],
    lambda t: t.sort_by("x"), lambda t: t.aggregate("x", {"n": len}),
    lambda t: t.window("x", {"n": len}),
    lambda t: t.rename_columns({"x": "new"}), lambda t: t.drop("x"),
    lambda t: t.left_join(Table({"k": [1]}), "x", "k"),
    lambda t: Table({"k": [1]}).inner_join(t, "k", "x"),
])
def test_string_consumers_reject_ambiguity(action):
    with pytest.raises(SerifKeyError, match="ambiguous"):
        action(collision("ok", "X!", "x"))


def test_writes_resolve_all_targets_before_mutating():
    t = collision("ok", "x", "x")
    with pytest.raises(SerifKeyError, match="ambiguous"):
        t.x = [10, 20]
    with pytest.raises(SerifKeyError, match="ambiguous"):
        t[0, "x"] = 9
    with t.batch():
        with pytest.raises(SerifKeyError, match="ambiguous"):
            t[0, ["ok", "x"]] = [8, 9]
    assert list(t[0]) == [1, 2, 3]
    t.x__1 = [10, 20]
    t[0, "x__2"] = 30
    assert list(t[0]) == [1, 10, 30]
    assert t.drop("x__1").x[0] == 30
    assert t.rename_columns({1: "new"}).new[0] == 10


def test_literal_indexed_name_cannot_redirect_a_string_write():
    t = collision("x", "x", "x__1")
    with pytest.raises(SerifKeyError, match="ambiguous"):
        t[0, "x__1"] = 99
    assert t.x__1 is t.cols(1)
    assert t.x__1_ is t.cols(2)
    assert list(t[0]) == [1, 2, 3]


def test_empty_labels_have_positional_accessors():
    t = collision("", "", "!!!")
    with pytest.raises(SerifKeyError, match="ambiguous"):
        t[""]
    assert t.col0_ is t.cols(0)
    assert t[0].col1_ == 2
    assert t["!!!"] is t.cols(2)


def test_hidden_duplicate_still_changes_visible_header():
    t = collision("x", *(f"v{i}" for i in range(20)), "x", "end")
    assert ".x__0" in repr(t)
    assert ".x__21" in repr(t)


def test_deferred_parquet_resolves_without_gathering_ambiguous_data(tmp_path):
    t = collision("x", "x")
    path = str(tmp_path / "collision.parquet")
    t.to_parquet(path)
    loaded = Table.from_parquet(path)
    with pytest.raises(SerifKeyError, match="ambiguous"):
        loaded.x
    with pytest.raises(SerifKeyError, match="ambiguous"):
        loaded["x"]
    assert not loaded._gathered
    assert list(loaded.x__0) == [1, 2]
    assert list(loaded.x__1) == [2, 3]
    assert loaded._mat is None


def test_positional_alias_cannot_shadow_an_unrelated_label():
    t = Table({"x": [1], "col0_": [2]})
    with pytest.raises(AttributeError):
        _ = t.col0_
    assert t["col0_"] is t.col0 is t.cols(1)
    unnamed = collision(None, "col0_")
    assert unnamed.col0_ is unnamed.cols(0)
    with pytest.raises(SerifKeyError, match="ambiguous"):
        _ = unnamed["col0_"]


def test_unique_indexed_spelling_and_literal_collision():
    t = Table({"id": [1], "id__0": [2]})
    assert t.id__0 is t.cols(0)
    assert t.id__0_ is t.cols(1)
    with pytest.raises(SerifKeyError, match="ambiguous"):
        _ = t["id__0"]
    assert list(t["id__0_"]) == [2]


def test_batch_rename_rebuilds_collision_map_and_keeps_old_snapshot():
    t = Table({"x": [1], "y": [2]})
    old = t[Vector([True])]
    with t.batch():
        with pytest.warns(UserWarning, match="Duplicate column name"):
            t.y.vector_name = "x"
        with pytest.raises(SerifKeyError, match="ambiguous"):
            _ = t.x
        t.x__0.vector_name = "z"
    assert t.x[0] == 2
    assert t.z[0] == old.x[0] == 1
    assert old.y[0] == 2
