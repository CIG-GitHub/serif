# Vector

[API reference](README.md) · [Constructor](construction.md#vector) · [Vector.filled](construction.md#vectorfilled) · [Strings, categories and dates](typed.md) · [Math and statistics](numeric.md)

A Vector holds an ordered sequence of values. This page covers one-dimensional
Vectors, including columns read from a Table. The available methods also
depend on the values' type. For example, a string Vector has `upper()` and
an integer Vector has `bit_length()`. Use `dir(v)` to inspect a particular Vector.

| Task | Members |
|---|---|
| [Inspect](#inspection) | `shape`, `ndims`, `schema`, `len(v)` |
| [Name, copy or protect](#names-copies-and-freezing) | `vector_name`, `alias`, `copy`, `freeze`, `frozen` |
| [Convert](#conversion) | `cast`, `to_object` |
| [Handle missing values](#missing-values) | `is_na`, `fillna`, `coalesce`, `dropna` |
| [Test membership or type](#membership-and-types) | `is_in`, `is_type` |
| [Order or deduplicate](#ordering-and-uniqueness) | `sort_by`, `unique` |
| [Shift bits](#bit-shifts) | `bit_lshift`, `bit_rshift` |
| [Summarize](#reductions) | `first`, `last`, `count`, `min`, `max`, `sum`, `mean`, `stdev`, `all`, `any`, `constant` |

## Inspection

| Expression | Result |
|---|---|
| `len(v)` | Number of positions, including missing values. |
| `v.shape` | The tuple `(len(v),)`, even when empty. |
| `v.ndims()` | `1` for a one-dimensional Vector and `2` for a Table. |
| `v.schema()` | A [`Schema`](construction.md#schema) with `kind` and `nullable`, or `None` for an untyped empty Vector. |
| `list(v)` | Values in order, including `None`. |

```python
from serif import Vector

units = Vector([4, None, 2])
assert units.shape == (3,)
assert units.schema().kind is int
assert len(units) == 3
assert units.count() == 2
```

`if v` and `bool(v)` raise `SerifTypeError`. Use `len(v) > 0` to check for
positions, `v.count() > 0` to check for known values, or `v.any()` to check
for a truthy value. See [Vector indexing](../indexing.md#1-vector-indexing)
for positions, slices and masks.

## Names, copies and freezing

| Expression | Effect |
|---|---|
| `v.vector_name` | Read the label, or `None` if unnamed. Assign a new label or assign `None` to clear it. |
| `v.alias(new_name)` | Rename `v` in place and return the same object. |
| `v.copy(new_values=None, name=...)` | Return an independent, mutable Vector. Omit `name` to keep the label or pass `name=None` to clear it. |
| `v.freeze()` | Permanently prevent assignment and renaming. Return the same object. Repeated calls are safe. |
| `v.frozen` | Read-only Boolean. Also true for a column of a frozen Table. |

```python
from serif import Vector

units = Vector([4, 2])
same = units.alias("units")
assert same is units
units.freeze()

revised = units.copy(name="revised")
revised[0] = 5
assert units.frozen and not revised.frozen
assert list(units) == [4, 2]
assert list(revised) == [5, 2]
```

**Copying values.** A regular copy can share storage until a write.
It does not recursively copy Python objects stored as values.

**Replacing values.** On a typed, non-categorical Vector, `v.copy([5, 6])`
uses the existing schema with new values. Supply compatible values or use
`Vector(values)` to infer a fresh schema. Passing `[]` creates an empty
result. On a categorical Vector, `v.copy()` keeps the categories, while
passing replacement values positionally builds a plain Vector by inference.

**Table columns.** A column can be read-only even when `v.frozen` is
`False`. Outside an active `batch()`, assigning to or renaming a column
directly raises `SerifTypeError`, as does editing a frozen Vector. Use
`t.units.copy()` for a private Vector, `t[0, "units"] = 5` to change a cell
or `t.rename_columns({"units": "qty"})` to return a renamed Table.
See [mutation](../mutation.md) and [aliasing](../aliasing.md).

## Conversion

Both methods return a new Vector of the same length and preserve the name.

- **`v.cast(target_type)`** applies a Python type or callable to each known
  value and leaves `None` in place. A type supplies the result kind. For
  other callables, Serif infers the kind from the results. The `date` and
  `datetime` targets accept ISO-formatted strings. If a conversion fails,
  `SerifValueError` identifies the zero-based position and offending value.
- **`v.to_object()`** keeps the values and changes the kind to `object`,
  allowing mixed types. It preserves the schema's nullable flag. An
  untyped empty Vector gets `Schema(object, True)`.

```python
from serif import Vector

raw = Vector(["10", None, "12"], name="units")
units = raw.cast(int)
assert list(units) == [10, None, 12]
assert units.vector_name == "units"

display = units.to_object()
display[1] = "pending"
assert list(display) == [10, "pending", 12]
assert units[1] is None
```

## Missing values

Only `None` is missing. Zero, `False`, an empty string and floating-point
NaN are values. Each operation returns a new Vector and leaves its inputs
unchanged.

| Expression | Result |
|---|---|
| `v.is_na()` | Boolean mask of the same length, true at each `None`. |
| `v.fillna(value)` | Replace each `None` with one scalar. Passing `None` leaves the values unchanged. |
| `v.coalesce(*others)` | At each position, take the first known value from `v` and then the fallback Vectors in argument order. If all are missing, keep `None`. |
| `v.dropna()` | Keep the known values in order. The result has length `v.count()` and a non-nullable schema if typed. |

```python
from serif import Vector

actual = Vector([0, None, 7, None], name="units")
estimate = Vector([9, 3, 8, None])
assert list(actual.is_na()) == [False, True, False, True]
assert list(actual.fillna(0)) == [0, 0, 7, 0]
assert list(actual.coalesce(estimate)) == [0, 3, 7, None]
assert list(actual.dropna()) == [0, 7]
```

`fillna`, `coalesce` and `dropna` keep the receiver's name. `is_na`
returns an unnamed mask.

**Scalar replacement.** On a typed Vector, `fillna` checks the value even if
no positions are missing. It can widen `int` to `float` or `complex`, `float` to `complex`,
and `date` to `datetime`. An unsupported replacement raises `SerifValueError`.

**Fallback columns.** `coalesce` requires at least one additional Vector.
Missing arguments or unequal lengths raise `SerifValueError`. Passing a
scalar, list or Table as a fallback raises `SerifTypeError`.

Serif finds a common kind before choosing values. An integer column with
a float fallback produces floats even if the integer column is complete.
An all-missing `object` column can take its kind from another column.
Incompatible kinds such as `int` and `str` raise `SerifTypeError` even if
the fallback would go unused.

## Membership and types

Both methods return an unnamed Boolean Vector with one result per input position.

**`v.is_in(members)`** compares values using Python equality. Pass an
iterable such as a list, tuple, set or Vector. A single string needs
brackets, as in `v.is_in(["tea"])`. Bare strings, bytes, bytearrays and
non-iterables raise `SerifTypeError`. Serif can warn when a member's type
is incompatible with the Vector's kind.

Including `None` in `members` makes missing positions match. Otherwise
they remain unknown, even when `members` is empty.

**`v.is_type(types)`** applies Python's `isinstance` at each position.
Pass a type or tuple of types. Subclasses count, so a Boolean matches
`int`. Use `type(None)` to match missing values. This mask always
contains only `True` and `False`.

```python
from serif import Vector

v = Vector([1, None, 2])
assert list(v.is_in([2.0])) == [False, None, True]
assert list(v.is_in([2.0, None])) == [False, True, True]
assert list(v.is_type(int)) == [True, False, True]
assert list(v.is_type(type(None))) == [False, True, False]
```

See [filtering and assignment](../null-semantics.md#filtering-and-assignment)
for how a missing mask value affects a selection.

## Ordering and uniqueness

**`v.sort_by(reverse=False, na_last=True)`** returns a stably sorted
Vector with the same name and schema. Equal values keep their relative
order. `reverse=True` sorts known values in descending order. Independently,
`na_last=False` puts missing values first. Both flags require Booleans or
raise `SerifTypeError`. The known values must be mutually orderable.
Categorical values follow their category order.

**`v.unique()`** returns a new, unnamed Vector containing the first
occurrence of each distinct value in input order, including at most
one `None`. It also works with unhashable values such as lists.

```python
from serif import Vector

v = Vector([3, None, 1, 3, None])
assert list(v.sort_by(reverse=True)) == [3, 3, 1, None, None]
assert list(v.sort_by(na_last=False)) == [None, None, 1, 3, 3]
assert list(v.unique()) == [3, None, 1]
assert list(v) == [3, None, 1, 3, None]
```

## Bit shifts

`v.bit_lshift(other)` and `v.bit_rshift(other)` shift integer values left
or right. The [`<<` and `>>` operators](../gotchas.md#-and--build-tables)
combine data.

Pass a single non-negative integer to shift every value by the same amount,
or an equal-length Vector, list or tuple of counts to shift by position.
The result is a new, unnamed Vector of the same length. A missing value
or a missing count in a sequence produces `None` at that position. A Table
of counts applies the operation column by column and returns a Table.

```python
from serif import Vector

v = Vector([3, None, 8])
assert list(v.bit_lshift(1)) == [6, None, 16]
assert list(v.bit_rshift(Vector([0, 1, 2]))) == [3, None, 2]
```

Unequal lengths raise `SerifValueError`. Unsupported operand types raise
`SerifTypeError`. A negative shift count raises `ValueError` when evaluated.

## Reductions

| Expression | Result |
|---|---|
| `v.first()`, `v.last()` | Value at the first or last position, including `None`. Both return `None` when empty. |
| `v.count()` | Number of known values. On strings, `v.count(sub)` instead counts occurrences in each string. |
| `v.min()`, `v.max()` | Smallest or largest known value, or `None` if there are none. |
| `v.sum()`, `v.mean()` | Sum or arithmetic mean of known numbers. With no known numbers the sum is zero and the mean is `None`. |
| `v.stdev(population=False)` | Sample standard deviation. Pass `population=True` for the population calculation. |
| `v.all(warn_on_empty=True)`, `v.any(warn_on_empty=True)` | Test whether all or any known values are truthy. With no known values, return `True` and `False` respectively and warn by default. |
| `v.constant(value, *, dtype=None, nullable=None)` | Build a callable that returns a fixed value per group. It ignores the receiver's values. |

See [reductions and missing values](../null-semantics.md#aggregations)
and [grouped aggregation](../joins-aggregations.md#aggregate-group-and-summarize).
