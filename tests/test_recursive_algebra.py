"""Laws relating Table operations to independent Vector operations."""

import pytest

from serif import Table, Vector


@pytest.fixture(params=["no-columns", "no-rows", "singleton", "nullable", "dense"])
def table(request):
    if request.param == "no-columns":
        return Table()
    if request.param == "no-rows":
        return Table({"x": Vector(dtype=int), "y": Vector(dtype=float)})
    if request.param == "singleton":
        return Table({"x": [7]})
    if request.param == "nullable":
        return Table({"x": [3, None, -1], "y": [None, 0, 5]})
    return Table({"x": list(range(4096)), "y": list(range(4096, 0, -1))})


def test_row_access_transposes_column_traversal():
    t = Table({"x": [1, 3, 5], "y": [2, 4, 6]})
    assert t.shape == (3, 2)
    assert len(t) == 3
    assert [list(c) for c in t.cols()] == [[1, 3, 5], [2, 4, 6]]
    assert [list(row) for row in t] == [[1, 2], [3, 4], [5, 6]]
    assert list(t[1]) == [3, 4]
    assert list(t.sum()) == [9, 12]


@pytest.mark.parametrize("op", [
    pytest.param(lambda x: x + 2, id="scalar"),
    pytest.param(lambda x: x * x, id="pairwise"),
    pytest.param(lambda x: x > 1, id="comparison"),
    pytest.param(lambda x: -x, id="negation"),
])
def test_pointwise_operations_lift_over_columns(table, op):
    result = op(table)
    assert isinstance(result, Table)
    assert result.ndims() == table.ndims() == 2
    assert result.shape == table.shape
    for actual, source in zip(result.cols(), table.cols(), strict=True):
        expected = op(source)
        assert actual.schema() == expected.schema()
        assert list(actual) == list(expected)


@pytest.mark.parametrize("method", ["sum", "count"])
def test_reduction_consumes_one_dimension(table, method):
    result = getattr(table, method)()
    assert isinstance(result, Vector)
    assert result.ndims() == 1
    assert result.shape == (table.shape[1],)
    assert list(result) == [getattr(c, method)() for c in table.cols()]


def test_row_selection_commutes_with_pointwise_addition(table):
    mask = Vector([i % 3 == 0 for i in range(len(table))], dtype=bool)
    before = table[mask] + 2
    after = (table + 2)[mask]
    assert before.shape == after.shape == (sum(mask), table.shape[1])
    for left, right, source in zip(before.cols(), after.cols(), table.cols(), strict=True):
        assert list(left) == list(right) == list(source[mask] + 2)
