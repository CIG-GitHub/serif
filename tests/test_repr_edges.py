"""Display contracts for sample values, shape, names and truncation."""

from serif import Table, Vector
from serif._vector.storage import ArrayStorage


def test_vector_repr_with_nan():
    r = repr(Vector([1.0, float('nan')]))
    assert 'nan' in r
    assert '1.0' in r


def test_vector_repr_with_inf():
    r = repr(Vector([float('inf'), -float('inf'), 2.5]))
    assert 'inf' in r
    assert '-inf' in r


def test_table_repr_with_nan_column():
    r = repr(Table({'x': [1.0, float('nan')], 'y': [1, 2]}))
    assert 'nan' in r


def test_finite_float_formatting_unchanged():
    r = repr(Vector([2.0, 3.5]))
    assert '2.0' in r
    assert '3.5' in r


def test_vector_repr_reads_only_displayed_head_and_tail(monkeypatch):
    vector = Vector(range(100))
    storage = vector._storage
    positions = []
    original_getitem = ArrayStorage.__getitem__

    def recording_getitem(self, index):
        if self is storage:
            positions.append(index)
        return original_getitem(self, index)

    def forbidden_full_read(*args, **kwargs):
        raise AssertionError('repr converted or iterated the complete column')

    monkeypatch.setattr(ArrayStorage, '__getitem__', recording_getitem)
    monkeypatch.setattr(ArrayStorage, '__iter__', forbidden_full_read)
    monkeypatch.setattr(ArrayStorage, 'to_tuple', forbidden_full_read)

    rendered = repr(vector)

    assert positions == [0, 1, 2, 3, 4, 5, 94, 95, 96, 97, 98, 99]
    assert '...' in rendered


def test_nullable_strings_are_distinct_and_stay_on_one_line():
    values = ["None", None, "", " ", "...", "a\nb", "a\\nb", "\t", "\x1b[31m"]
    t = Table({"text": values})
    expected = [repr(value) for value in values]
    for obj in (t, t.text):
        assert [line.rstrip() for line in repr(obj).splitlines()[1:-2]] == expected
    for index, value in enumerate(values):
        assert repr(t[index]) == f"Row({index}: {value!r})"


def test_displayed_floats_round_trip():
    values = [1.0000001, 1.0000002, -0.0, 0.0, 5e-324, 1e200]
    t = Table({"x": values})
    for obj in (t, t.x):
        assert [line.strip() for line in repr(obj).splitlines()[1:-2]] == [
            repr(x) for x in values
        ]


def test_empty_vectors_keep_dimension_name_and_dtype():
    v = Vector([], dtype=int, name="count me")
    assert v.shape == (0,)
    assert repr(v) == "'count me'\n\n# 0 element vector <int>"
    assert repr(Vector([1, None])[:0]) == "# 0 element vector <int?>"
    assert repr(Vector()) == "# 0 element vector <untyped>"
    assert repr(Vector([], dtype=object)) == "# 0 element vector <object>"
    t = Table({"": [], "typed": Vector([], dtype=float)})
    assert "''" in repr(t._)
    assert "[untyped]" in repr(t)
    assert "[float]" in repr(t)


def test_odd_limits_and_literal_ellipsis(monkeypatch):
    from serif import display

    t = Table({"text": ["...", "second", "hidden", "end"]})
    for limit, expected in [(1, ["'...'", "..."]), (3, ["'...'", "'second'", "...", "'end'"])]:
        monkeypatch.setattr(display, "_REPR_ROWS_DEFAULT", limit)
        for obj in (t, t.text):
            assert [line.rstrip() for line in repr(obj).splitlines()[1:-2]] == expected


def test_truncated_headers_show_real_accessors_and_literal_ellipsis():
    import pytest

    names = ["...", "a b", "a\nb", "", "first!"] + [f"x{i}" for i in range(7)]
    with pytest.warns(UserWarning) as caught:
        t = Table({name: [i] for i, name in enumerate(names)})
    assert len(caught) == 2
    assert any("Duplicate column name" in str(w.message) for w in caught)
    assert any("reserved" in str(w.message) for w in caught)
    headings, accessors = repr(t).splitlines()[:2]
    assert "'...'" in headings and "'a\\nb'" in headings
    assert accessors.split()[5] == "..."
    for accessor, index in zip(accessors.split(), [0, 1, 2, 3, 4, None, 7, 8, 9, 10, 11]):
        if index is not None:
            assert accessor.startswith(".")
            assert list(getattr(t, accessor[1:])) == [index]
    for index, line in enumerate(repr(t._).splitlines()):
        assert list(getattr(t, line.split()[0][1:])) == [index]


def test_object_equality_is_never_used_for_truncation():
    class Value:
        def __eq__(self, other):
            raise AssertionError("display compared user data")

        def __repr__(self):
            return "value"

    assert repr(Vector([Value()], dtype=object)).startswith("value\n")


def test_category_order_quotes_separators_and_handles_one_long_label():
    from serif.display import _category_order_str

    assert _category_order_str(("low < mid", "high\n")) == "'low < mid' < 'high\\n'"
    assert _category_order_str(("x" * 60,)) == "x" * 60
