# Construction

[API reference](README.md)

Use [`Vector`](#vector) for a sequence of values and [`Table`](#table) for rows
or columns. Use [`Schema`](#schema) to specify a type and nullability, or
[`Vector.filled`](#vectorfilled) to repeat a value.

## Vector

`Vector(initial=(), dtype=None, name=None)`

Build a new Vector from an iterable of scalar values. For `n` values, the
shape is `(n,)`. Serif consumes iterators during construction.

| Argument | Meaning |
|---|---|
| `initial` | Values in iteration order. Omit for an empty Vector. |
| `dtype` | Leave at `None` for inference, or supply a Python type or a [`Schema`](#schema). |
| `name` | Optional label available as `v.vector_name`. The default is `None`. |

Unexpected keywords raise `TypeError` before Serif consumes the input.
Use `dtype=int` for a non-nullable integer Vector. The `typesafe` option
belongs to [`Vector.filled`](#vectorfilled).

```python
from serif import Schema, Vector

units = Vector([3, None, 5], name="units")
assert units.shape == (3,)
assert units.vector_name == "units"
assert units.schema() == Schema(int, True)
```

**A sequence of Vectors builds a Table.** If a nonempty list or tuple
contains only one-dimensional Vectors, Serif treats them as columns.
Unequal lengths raise `SerifValueError`. For the row interpretation of
nested Python lists, use [`Table`](#table).

```python
from serif import Table, Vector

columns = [Vector([1, 2, 3]), Vector([4, 5, 6])]
t = Vector(columns)
assert isinstance(t, Table)
assert t.shape == (3, 2)
```

### Inferred types

With `dtype=None`, the non-missing values determine the kind. A `None`
anywhere in the input makes the result nullable.

| Expression | Result of `.schema()` |
|---|---|
| `Vector()` | `None` |
| `Vector([], dtype=int)` | `Schema(int, False)` |
| `Vector([None, None])` | `Schema(object, True)` |
| `Vector([None, 3, 5])` | `Schema(int, True)` |
| `Vector([3, 2.5])` | `Schema(float, False)` |
| `Vector([3, "five"])` | `Schema(object, False)` |

Mixed numeric values promote in the order `bool`, `int`, `float`, `complex`.
Mixing `date` and `datetime` selects `datetime`. Incompatible kinds such as
`int` and `str` infer `object`.

## Schema

`Schema(kind, nullable)`

An immutable named tuple with two fields. `kind` is the Python type of the
values. `nullable` is a Boolean that controls whether construction accepts
`None`. Pass a Schema as `dtype` to declare a type even when the input is
empty or contains only missing values.

```python
from serif import Schema, Vector

quantity = Schema(int, True)
pending = Vector([None, None], dtype=quantity)
assert pending.schema().kind is int
assert pending.schema().nullable is True
```

### Explicit types and errors

A bare type such as `dtype=int` means `Schema(int, False)`. Even
`dtype=object` rejects `None`. Use `Schema(object, True)` for mixed values
that can include `None`.

- **`SerifTypeError`** — A value is incompatible with the requested schema.
  For example, `dtype=int` accepts Booleans as integers but rejects `"3"`,
  `3.0` and `None`.
- **`SerifValueError`** — Converting an integer to `float` or `complex`
  would lose precision. This applies to both inferred and explicit types.
  For example, `Vector([2**53 + 1, 1.5])` raises. Pass `dtype=object` to
  preserve both values exactly.

See [missing values](../null-semantics.md) for how operations handle `None`.

## Vector.filled

`Vector.filled(value, length, typesafe=False)`

Return a new Vector of shape `(length,)` with the same value at each
position. Serif infers the kind from `value`. Repeating a mutable Python
object repeats the same reference.

```python
from serif import Schema, Table, Vector

t = Table({"item": ["coffee", "tea"], "units": Vector.filled(0, 2)})
assert list(t.units) == [0, 0]
assert Vector.filled(0, 0).schema() == Schema(int, False)
```

For positive lengths, `Vector.filled(None, length)` has schema
`Schema(object, True)`. At length zero the schema is `Schema(object, False)`.
`typesafe=True` requires a non-nullable schema. Repeating `None` a positive
number of times raises `SerifTypeError`. A length of zero remains valid.

A Boolean or non-integer length raises `SerifTypeError`. A negative integer
raises `SerifValueError`. Calling `Table.filled(value, length)`
raises `SerifTypeError`. Build each repeated column with `Vector.filled`.

## Table

`Table(initial=(), dtype=None, name=None)`

Return a new Table with shape `(rows, columns)`. `len(t)` counts rows.
The optional `name` labels the table and is available as `t.table_name`.

### Rows or columns

| `initial` | Interpretation | Column names |
|---|---|---|
| Dict of iterables or one-dimensional Vectors | One column per key, in insertion order | Dict keys override any Vector names |
| List or tuple of one-dimensional Vectors | One column per Vector, in order | Each Vector's name |
| Rectangular list or tuple of lists or tuples | One row per inner sequence | `None` for each column |
| Omitted or empty sequence | Zero rows and zero columns | No names |

```python
from serif import Table, Vector

rows = Table([[1, 2, 3], [4, 5, 6]])
assert rows.shape == (2, 3)
assert list(rows.cols(0)) == [1, 4]

columns = Table([Vector([1, 2, 3]), Vector([4, 5, 6])])
assert columns.shape == (3, 2)
assert list(columns.cols(0)) == [1, 2, 3]
```

All columns must have equal lengths. Unequal column lengths, ragged rows
and rows with zero columns such as `Table([[]])` raise `SerifValueError`.
Zero rows with named columns are valid.

### Column types

Serif infers each column separately. Leave `Table`'s `dtype` at `None`.
It applies to the table itself and does not set individual column types.
To declare them, pass typed Vectors and inspect each column with `.schema()`.

```python
from serif import Schema, Table, Vector

sales = Table({
    "item": Vector([], dtype=str),
    "units": Vector([], dtype=Schema(int, True)),
}, name="sales")
assert sales.shape == (0, 2)
assert sales.table_name == "sales"
assert sales.units.schema() == Schema(int, True)
```

### Names and ownership

A Table takes a snapshot of each input Vector. Assigning to the original
Vector leaves the table unchanged. Outside `batch()`, columns are read-only.
Write through the table to edit a cell. A column read before the edit
keeps its earlier values.

```python
from serif import Table, Vector

source = Vector([3, 5], name="quantity")
t = Table({"units": source})
assert source.vector_name == "quantity"
assert t.column_names() == ["units"]

source[0] = 9
assert t.units[0] == 3

previous = t.units
t[0, "units"] = 7
assert (source[0], previous[0], t.units[0]) == (9, 3, 7)
```

Column names may repeat. Construction can warn about collisions, and an
ambiguous lookup raises `SerifKeyError`. Select by position with `t.cols(i)`
or see [naming](../naming.md) for indexed accessors.

See also [the table model](../table-model.md), [mutation](../mutation.md)
and [aliasing](../aliasing.md).
