"""Public diagnostics for argument type mismatches."""

import pytest

from serif import SerifTypeError, Table, Vector


class Unprintable:
    def __repr__(self):
        raise AssertionError("Diagnostics must not render user data")


DIRECTION = "Use True for descending or False for ascending."
SCALAR = "reverse to be a boolean, a list of booleans or a tuple of booleans"
PER_KEY = "one boolean per sort key in reverse"


@pytest.mark.parametrize(
    "options, rule, received, hint",
    [
        ({"reverse": 1}, SCALAR, "1 (int)", DIRECTION),
        ({"reverse": Unprintable()}, SCALAR, "Unprintable", DIRECTION),
        ({"reverse": [True, 1]}, PER_KEY, "1 (int) at zero-based index 1", DIRECTION),
        ({"reverse": (0, False)}, PER_KEY, "0 (int) at zero-based index 0", DIRECTION),
        (
            {"na_last": 0}, "na_last to be a boolean", "0 (int)",
            "Use True to put missing values last or False to put them first.",
        ),
    ],
)
def test_sort_flag_diagnostics(options, rule, received, hint):
    table = Table({"a": [1, 1], "b": [2, 1]})
    with pytest.raises(SerifTypeError) as error:
        table.sort_by(["a", "b"], **options)
    assert str(error.value).splitlines() == [
        f"Table.sort_by() expected {rule}.",
        f"Received {received}.",
        hint,
    ]


def test_sort_accepts_boolean_flags():
    table = Table({"a": [1, 1], "b": [2, 1]})
    result = table.sort_by(["a", "b"], reverse=[True, False], na_last=False)
    assert list(result.b) == [1, 2]


def test_shared_validation_preserves_unqualified_messages():
    with pytest.raises(SerifTypeError) as error:
        Vector([1, 2]).sort_by(reverse=1)
    assert str(error.value) == "reverse must be bool, got int"
