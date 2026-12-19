"""A join may merge only the two source columns it can identify."""
import pytest

from serif import Schema, Table, Vector


@pytest.mark.parametrize("method, keys, nullable", [
    ("inner_join", [1], False),
    ("left_join", [1, None], True),
    ("full_join", [1, None, 7], True),
])
def test_external_left_key_keeps_real_right_key(method, keys, nullable):
    left = Table({"x": [1, 2]})
    right = Table({"k": [1, 7], "z": [10, 70]})
    external = Vector([1, 2], name="k")
    result = getattr(left, method)(right, external, "k")
    assert result.column_names() == ["x", "k", "z"]
    assert list(result.k) == keys
    assert result.k.schema() == Schema(int, nullable)
    assert list(result.z) == [None if k is None else 10 * k for k in keys]


def test_external_right_key_never_fills_left_column():
    left = Table({"k": [1, 2]})
    right = Table({"z": [10, 70]})
    result = left.full_join(right, "k", Vector([1, 7], name="k"))
    assert result.column_names() == ["k", "z"]
    assert list(result.k) == [1, 2, None]
    assert list(result.z) == [10, None, 70]


@pytest.mark.parametrize("copy_left", [True, False])
def test_key_copy_is_external_even_when_it_shares_storage(copy_left):
    left = Table({"k": [1, 2]})
    right = Table({"k": [1, 7]})
    a, b = (left.k.copy(), right.k) if copy_left else (left.k, right.k.copy())
    with pytest.warns(UserWarning, match="Duplicate column name"):
        result = left.full_join(right, a, b)
    assert result.column_names() == ["k", "k"]
    assert list(result.cols(0)) == [1, 2, None]
    assert list(result.cols(1)) == [1, None, 7]


def test_only_owned_components_of_composite_key_merge():
    left = Table({"region": ["a", "b"], "x": [1, 2]})
    right = Table({"k": [1, 7, None], "region": ["a", "c", "d"]})
    result = left.full_join(
        right, ["region", Vector([1, 2], name="k")], ["region", "k"]
    )
    assert result.column_names() == ["region", "x", "k"]
    assert list(result.region) == ["a", "b", "c", "d"]
    assert list(result.k) == [1, None, 7, None]


def test_repeated_pair_only_merges_once():
    left = Table({"k": [1]})
    right = Table({"k": [2]})
    result = left.full_join(right, [left.k, left.k], [right.k, right.k])
    assert result.column_names() == ["k"]
    assert list(result.k) == [1, 2]


@pytest.mark.parametrize("reverse", [False, True])
def test_competing_pairs_keep_every_source_column(reverse):
    single = Table({"k": [1]})
    with pytest.warns(UserWarning, match="Duplicate column name"):
        double = Table([Vector([2], name="k"), Vector([3], name="k")])
    with pytest.warns(UserWarning, match="Duplicate column name"):
        if reverse:
            result = double.full_join(single, list(double.cols()), ["k", "k"])
        else:
            result = single.full_join(double, ["k", "k"], list(double.cols()))
    assert result.column_names() == ["k"] * 3
    expected = ([[2, None], [3, None], [None, 1]] if reverse
                else [[1, None], [None, 2], [None, 3]])
    assert [list(c) for c in result.cols()] == expected


def test_unnamed_owned_keys_still_merge():
    left, right = Table([Vector([1])]), Table([Vector([2])])
    result = left.full_join(right, left.cols(0), right.cols(0))
    assert result.column_names() == [None]
    assert list(result.cols(0)) == [1, 2]


def test_external_empty_key_does_not_change_output_schema():
    left = Table({"x": Vector([], dtype=int)})
    right = Table({"k": Vector([], dtype=int)})
    result = left.full_join(right, Vector([], dtype=int, name="k"), "k")
    assert result.shape == (0, 2)
    assert result.column_names() == ["x", "k"]
    assert result.k.schema() == Schema(int, True)


@pytest.mark.parametrize("a, b", [([], []), ([1], [2]), ([2**53 + 1], [1.5])])
def test_shared_object_key_preserves_its_declared_schema(a, b):
    left = Table({"k": Vector(a, dtype=object)})
    right = Table({"k": Vector(b, dtype=object)})
    result = left.full_join(right, "k", "k")
    assert result.k.schema() == Schema(object, True)
    assert list(result.k) == a + b


@pytest.mark.parametrize("keys", [[], [7]])
def test_untyped_empty_left_key_uses_known_right_schema(keys):
    left = Table({"k": []})
    right = Table({"k": Vector(keys, dtype=int)})
    result = left.full_join(right, "k", "k")
    assert result.k.schema() == Schema(int, True)
    assert list(result.k) == keys
