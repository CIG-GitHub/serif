"""Independent examples for contracts shared across execution paths."""
from datetime import datetime, timezone
from decimal import Decimal, localcontext
import operator
import warnings

import pytest

from serif import Schema, SerifTypeError, Table, Vector, read_parquet
from serif._execution import DECLINED
from serif._vector.storage import DecimalStorage
from serif.io import parquet


@pytest.mark.parametrize("op", [operator.add, operator.sub, operator.mul,
                                operator.mod, operator.floordiv, operator.truediv])
def test_boolean_arithmetic_uses_python_result_type(op):
    v = Vector([True, False, None], name="flag")
    for rhs in (True, Vector([True, True, True])):
        expected = [op(True, True), op(False, True), None]
        result = op(v, rhs)
        assert list(result) == expected
        assert result.schema() == Schema(type(expected[0]), True)
        assert type(result[0]) is type(expected[0])
        assert result.vector_name is None


def test_power_depends_on_values():
    assert list(Vector([2, None]) ** -1) == [0.5, None]
    assert list(2 ** Vector([-1, 2])) == [0.5, 4.0]
    assert list(Vector([2, 3, None]) ** Vector([-1, 2, -1])) == [0.5, 9.0, None]
    assert list(Vector([-1.0]) ** 0.5) == [(-1.0) ** 0.5]
    assert list(Vector([0, 1]) ** Vector([None, -1])) == [None, 1.0]
    with pytest.raises(ZeroDivisionError):
        Vector([0]) ** -1


@pytest.mark.parametrize("backend", ["rust", "numpy", "arrow"])
def test_public_dispatch_then_forced_decline(backend, monkeypatch):
    from serif._vector._arrow import operators as arrow
    from serif._vector._numpy import operators as numpy
    from serif._vector._rust import operators as rust

    paths = {
        "rust": (rust, "binop_storage", "_USE_RUST"),
        "numpy": (numpy, "binop_storage", "_USE_NUMPY"),
        "arrow": (arrow, "binop_ints", "_USE_ARROW"),
    }
    module, name, flag = paths[backend]
    if not getattr(module, flag):
        pytest.skip(f"{backend} unavailable")
    for key, (other, _, switch) in paths.items():
        if key != backend:
            monkeypatch.setattr(other, switch, False)
    original = getattr(module, name)
    calls = []

    def record(*args):
        result = original(*args) if not force_decline else DECLINED
        calls.append(result is not DECLINED)
        return result

    monkeypatch.setattr(module, name, record)
    left = Vector([7, None, -4], name="left")
    right = Vector([-2, 0, 5], name="right")
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        for force_decline in (False, True):
            result = left + right
            assert list(result) == [5, None, 1]
            assert type(result[0]) is type(result[2]) is int
            assert result.schema() == Schema(int, True)
            assert result.shape == (3,) and result.vector_name is None
        assert calls == [True, False]
        force_decline = False
        assert list(left + (2**63 - 1)) == [2**63 + 6, None, 2**63 - 5]
        assert calls[-1] is False
        with pytest.raises(ZeroDivisionError):
            left // Vector([0, 0, 1])
    assert list(left) == [7, None, -4] and list(right) == [-2, 0, 5]


@pytest.mark.parametrize("stamp", [
    datetime(2024, 11, 3, 1, 30, fold=1),
    datetime(2024, 11, 3, tzinfo=timezone.utc),
])
def test_reject_lossy_datetime_before_replacing_file(stamp, tmp_path):
    path = tmp_path / "existing.parquet"
    path.write_bytes(b"original")
    with pytest.warns(UserWarning):
        t = Table({"ts": [stamp]})
    with pytest.raises(SerifTypeError, match="naive"):
        t.to_parquet(path)
    assert path.read_bytes() == b"original"
    assert t.ts[0].fold == stamp.fold and t.ts[0].tzinfo is stamp.tzinfo


def test_decimal_roundtrip_independent_of_context(tmp_path, monkeypatch):
    path = tmp_path / "exact.parquet"
    values = [Decimal("123456789012345678901234567890123456.78"), None, Decimal("-0.01")]
    with localcontext() as context:
        context.prec = 4
        storage = DecimalStorage.from_iterable(values, 2, 38, nullable=True)
        assert list(storage) == values and storage[0] == values[0]
        Table({"amount": values, "tiny": [Decimal("0.00001"), None, None]}).to_parquet(path)
        for enabled in (True, False):
            monkeypatch.setattr(parquet, "_USE_ARROW", enabled)
            for reader in (read_parquet, parquet._read_parquet_eager):
                result = reader(path)
                assert list(result.amount) == values and result.amount[0] == values[0]
                assert result.amount.schema() == Schema(Decimal, True)
                assert result.tiny._storage._precision == 5
                assert result.tiny[0] == Decimal("0.00001")


@pytest.mark.parametrize("op", [operator.pos, operator.neg, abs])
@pytest.mark.parametrize("value", [True, 3 + 4j, -(2**63)])
def test_unary_schema_matches_python(op, value):
    result = op(Vector([value, None], name="x"))
    expected = op(value)
    assert result.schema() == Schema(type(expected), True)
    assert type(result[0]) is type(expected)
    assert list(result) == [expected, None]
    assert result.vector_name == "x"


def test_empty_power_with_known_scalar_exponent():
    v = Vector([], dtype=int)
    assert (v ** 2).schema() == Schema(int, False)
    assert (v ** -1).schema() == Schema(float, False)


@pytest.mark.parametrize("op, expected", [
    (operator.and_, [None, False, None]),
    (operator.or_, [True, None, None]),
    (operator.xor, [None, None, None]),
])
def test_unknown_scalar_both_directions(op, expected):
    v = Vector([True, False, None])
    for result in (op(None, v), op(v, None)):
        assert list(result) == expected
        assert result.schema() == Schema(bool, True)


def test_join_matches_nested_loop_and_skips_partial_nulls():
    left = [(2, "b"), (None, "a"), (2, "b"), (1, None), (1, "a")]
    right = [(2, "b"), (1, None), (1, "a"), (2, "b"), (None, "a")]

    def make(keys, name):
        return Table({"k": [k for k, _ in keys], "s": [s for _, s in keys],
                      name: list(range(len(keys)))})

    a, b = make(left, "li"), make(right, "ri")
    keys = ["k", "s"]
    r = a.inner_join(b, keys, keys, expect_right_unique=False)
    expected = [(i, j) for i, x in enumerate(left) for j, y in enumerate(right)
                if None not in x and x == y]
    assert r.column_names() == ["k", "s", "li", "ri"]
    assert list(zip(r.li, r.ri)) == expected
    assert r.shape == (len(expected), 4)


def test_group_and_window_row_identity_and_foreign_reducer():
    t = Table({"k": [2, 1, 2, 1], "i": [0, 1, 2, 3]})
    foreign = Table({"i": [11, 20, 30, 43]})
    assert list(t.sort_by("k").i) == [1, 3, 0, 2]
    r = t.aggregate("k", {"s": foreign.i.sum})
    assert list(zip(r.k, r.s)) == [(2, 41), (1, 63)]
    assert list(t.window("k", {"s": foreign.i.sum}).s) == [41, 63, 41, 63]
    with pytest.raises(ValueError, match="length"):
        t.aggregate("k", {"s": foreign.i[:1].sum})


def test_empty_groups_and_callback_failure():
    t = Table({"k": [2, 1], "i": [3, 4]})
    calls = []

    def fail(group):
        calls.append(list(group.i))
        raise RuntimeError("callback")

    assert t[:0].aggregate("k", {"result": fail}).shape == (0, 2)
    assert calls == []
    with pytest.raises(RuntimeError, match="callback"):
        t.aggregate("k", {"result": fail})
    assert calls == [[3]]
    assert list(t.i) == [3, 4]


def test_object_keys_follow_python_container_equality():
    nan = float("nan")
    for values in ([True, 1, False, 0], [nan, nan, float("nan")]):
        t = Table({"k": Vector(values, dtype=object), "i": list(range(len(values)))})
        groups = {}
        for i, value in enumerate(values):
            groups.setdefault(value, []).append(i)
        assert list(t.k.unique()) == list(groups)
        assert list(t.k.is_in([values[0]])) == [v in [values[0]] for v in values]
        result = t.aggregate("k", {"n": len})
        assert list(result.n) == [len(rows) for rows in groups.values()]
        assert list(result.k) == list(groups)
        other = Table({"k": t.k, "j": list(t.i)})
        joined = t.inner_join(other, "k", "k", expect_right_unique=False)
        assert list(zip(joined.i, joined.j)) == [
            (i, j) for i, v in enumerate(values) for j in groups[v]
        ]


def test_unhashable_object_keys():
    t = Table({"k": Vector([[1], [1], [2]], dtype=object)})
    assert list(t.k.unique()) == [[1], [2]]
    assert list(t.k.is_in([[1]])) == [True, True, False]
    with pytest.raises(TypeError):
        t.aggregate("k", {"n": len})
    with pytest.raises(SerifTypeError):
        t.inner_join(t, "k", "k")


def test_readme_python_examples(tmp_path, monkeypatch):
    import re
    from pathlib import Path

    readme = Path(__file__).resolve().parents[1] / "README.md"
    snippets = re.findall(r'\x60{3}python\n(.*?)\x60{3}', readme.read_text(encoding="utf8"), re.S)
    assert snippets
    monkeypatch.chdir(tmp_path)
    (tmp_path / "sales.csv").write_text("id,amount\n1,10\n2,200\n3,\n", encoding="utf8")
    namespace = {}
    for snippet in snippets:
        exec(compile(snippet, str(readme), "exec"), namespace)
    assert list(namespace["large_sales"].id) == [2]
    assert list(namespace["u"].amount) == [10, 200, None]


@pytest.mark.parametrize("method", ["aggregate", "window"])
@pytest.mark.parametrize("transform", ["unique", "sort_by", "dropna", "is_na"])
def test_empty_groups_reject_known_vector_transforms(method, transform):
    t = Table({"k": [1], "x": [2]})[:0]
    with pytest.raises(SerifTypeError, match="flat-only"):
        getattr(t, method)("k", {"bad": getattr(t.x, transform)})


def test_native_float_nan_is_not_an_object_identity_key():
    nan = float("nan")
    t = Table({"key": [nan, nan, None]})
    assert list(t.key.is_in([nan])) == [False, False, None]
    assert list(t.key.is_in([None])) == [False, False, True]
    assert len(t.key.unique()) == 3
    assert list(t.aggregate("key", {"n": len}).n) == [1, 1, 1]
    with pytest.raises(SerifTypeError):
        t.inner_join(t, "key", "key")


def test_file_replacement_after_partial_read(tmp_path):
    path = tmp_path / "source.parquet"
    Table({"key": [1, 2], "payload": [3, 4]}).to_parquet(path)
    source = read_parquet(path)
    selected = source[source.key > 1]
    Table({"key": [7], "payload": [8]}).to_parquet(path)
    for table in (selected, source, selected):
        with pytest.raises(ValueError, match="changed after read_parquet"):
            list(table.payload)
    assert list(source.key) == [1, 2]
    assert source.shape == (2, 2)


def test_decimal_bounds_preserve_destination(tmp_path):
    path = tmp_path / "existing.parquet"
    for value, error in [(Decimal("1e38"), OverflowError),
                         (Decimal("1e-39"), OverflowError),
                         (Decimal("NaN"), ValueError)]:
        path.write_bytes(b"original")
        with pytest.raises(error):
            Table({"x": [value]}).to_parquet(path)
        assert path.read_bytes() == b"original"


def test_constant_correlation_and_incomplete_pairs():
    import statistics

    x = Vector([1, None, 3, 5])
    y = Vector([1, 9, None, 7])
    assert x.stats.covariance(y) == statistics.covariance([1, 5], [1, 7])
    assert x[:1].stats.variance() is None
    with pytest.raises(statistics.StatisticsError):
        x.stats.correlation(Vector([1, 1, 1, 1]))
