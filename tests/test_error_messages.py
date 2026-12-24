"""Public diagnostics for argument type mismatches."""

import pytest

from serif import SerifTypeError, Table, Vector


class Unprintable:
    def __repr__(self):
        raise AssertionError("Diagnostics must not render user data")


@pytest.mark.parametrize(
    "options, detail",
    [
        ({"na_last": 0}, "na_last must be bool, got int"),
        ({"reverse": Unprintable()}, "reverse must be bool or sequence[bool], got Unprintable"),
        ({"reverse": [True, 1]}, "reverse[1] must be bool, got int"),
    ],
)
def test_sort_flag_diagnostics(options, detail):
    table = Table({"a": [1, 1], "b": [2, 1]})
    with pytest.raises(SerifTypeError) as error:
        table.sort_by(["a", "b"], **options)
    assert "Table.sort_by()" in str(error.value)
    assert detail in str(error.value)


def test_sort_accepts_boolean_flags():
    table = Table({"a": [1, 1], "b": [2, 1]})
    result = table.sort_by(["a", "b"], reverse=[True, False], na_last=False)
    assert list(result.b) == [1, 2]


def test_shared_validation_preserves_unqualified_messages():
    with pytest.raises(SerifTypeError) as error:
        Vector([1, 2]).sort_by(reverse=1)
    assert str(error.value) == "reverse must be bool, got int"
