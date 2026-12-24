"""Exercise packed UTF-8 paths and their decline conditions."""

from array import array

import pytest

from serif import Vector
from serif._vector._rust import strings
from serif._vector.storage import StringStorage

rs = pytest.importorskip("serif._rust")


def test_literal_operations_use_packed_input(monkeypatch):
    source = Vector(["a🍵🍵", "🍵", "", "🍵", "A\0B"])

    def unexpected(self):
        pytest.fail("decoded the source column")

    with monkeypatch.context() as patch:
        patch.setattr(StringStorage, "__iter__", unexpected)
        prefix = source.startswith("🍵")
        suffix = source.endswith("🍵")
        parts = source.split("🍵")
    assert list(prefix) == [False, True, False, True, False]
    assert list(suffix) == [True, True, False, True, False]
    assert list(parts) == [["a", "", ""], ["", ""], [""], ["", ""], ["A\0B"]]
    assert parts[1] is not parts[3]


def test_disabled_kernels_use_python(monkeypatch):
    source = Vector(["a-b", "b-a"])
    monkeypatch.setattr(strings, "_USE_RUST", False)
    assert list(source.startswith("a")) == [True, False]
    assert list(source.split("-")) == [["a", "b"], ["b", "a"]]


@pytest.mark.parametrize("data,offsets", [
    (b"\xff", [0, 1]),
    ("é".encode(), [0, 1, 2]),
    (b"abc", [0, 4]),
    (b"abc", [0, 3, 2]),
])
def test_invalid_utf8_or_offsets_decline(data, offsets):
    offsets = array("I", offsets)
    assert rs.string_boundary(data, offsets, b"a", False) is None
    assert rs.string_split(data, offsets, "-") is None
