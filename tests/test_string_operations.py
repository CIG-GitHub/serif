"""String fast paths must preserve Python's per-row semantics."""

import pytest

from serif import Schema, Vector
from serif._vector.storage import StringStorage


@pytest.mark.parametrize("values", [
    [],
    [None, None],
    ["", "Shop-A", "Shop-A", "-B--", "Café-🍵", "ß", "ΟΣ", "İ", "\0x"],
    ["abc", None, "ABC", "", None, "---"],
])
@pytest.mark.parametrize("method,args,kind", [
    ("lower", (), str),
    ("upper", (), str),
    ("startswith", ("Shop",), bool),
    ("endswith", ("🍵",), bool),
    ("startswith", ("",), bool),
    ("startswith", (("A", "C"),), bool),
    ("endswith", ("A", -3, 4), bool),
    ("startswith", ("\ud800",), bool),
    ("split", ("-",), list),
    ("split", ("--",), list),
    ("split", ("\ud800",), list),
    ("split", ("-", 1), list),
    ("split", (), list),
])
def test_string_methods_match_python(values, method, args, kind):
    source = Vector(values, dtype=Schema(str, True), name="source")
    result = getattr(source, method)(*args)
    expected = [
        None if item is None else getattr(item, method)(*args)
        for item in values
    ]
    assert list(result) == expected
    assert result.schema() == Schema(kind, None in values)
    assert result.vector_name is None
    assert list(source) == values


def test_argument_validation_stays_per_element():
    with pytest.raises(ValueError, match="empty separator"):
        Vector(["x"]).split("")
    with pytest.raises(TypeError):
        Vector(["x"]).lower(1)
    with pytest.raises(TypeError):
        Vector(["x"]).startswith(1)
    assert list(Vector(["a-b-c"]).split(sep="-", maxsplit=1)) == [["a", "b-c"]]
    assert list(Vector([None], dtype=Schema(str, True)).split("")) == [None]


def test_ascii_case_keeps_row_boundaries_without_decoding(monkeypatch):
    source = Vector(["Ab", "", None, "cD"])

    def unexpected(self):
        pytest.fail("decoded the source column")

    with monkeypatch.context() as patch:
        patch.setattr(StringStorage, "__iter__", unexpected)
        lower, upper = source.lower(), source.upper()
    assert list(lower) == ["ab", "", None, "cd"]
    assert list(upper) == ["AB", "", None, "CD"]
    lower[0] = "changed"
    assert list(source) == ["Ab", "", None, "cD"]
