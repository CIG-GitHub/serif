# Operators and indexing

[API reference](README.md) · [Table](table.md) · [Vector](vector.md)

## Combining data

| Expression | Result |
|---|---|
| `a >> b` for two Vectors | Combine equal-length columns into a Table. |
| `t >> other` | Add columns from a mapping, Vector or Table. Row counts must agree. |
| `a << b` for two Vectors | Concatenate values. |
| `t << other_table` | Append rows. Pair columns by **position**, even when their names differ. |

These expressions return new objects. For integer bit shifts, use
`bit_lshift(other)` or `bit_rshift(other)`.

```python
from serif import Table

t = Table({"price": [5, 7], "units": [2, 3]})
priced = t >> {"total": t.price * t.units}
assert list(priced.total) == [10, 21]
longer = t << Table({"price": [8], "units": [1]})
assert longer.shape == (3, 2)
assert t.shape == (2, 2)
```

## Reading and filtering

Positions start at zero. Slices exclude the stop position. A Boolean
mask must match the axis length. For filtering, only True selects a row.

| Expression | Result |
|---|---|
| `v[i]`, `v[start:stop:step]`, `v[mask]` | Scalar, slice or filtered Vector |
| `t[i]`, `t[start:stop]`, `t[mask]` | Row, row slice or filtered Table |
| `t.price`, `t["Price ($)"]` | Column Vector by usable dot name or original name |
| `t["a", "b"]` | Selected columns in the requested order |
| `t[i, "a"]`, `t[:, 0]`, `t[mask, :]` | One cell, first column or filtered rows |
| `len(t)`, `iter(t)` | Row count and an iterator over stable rows |
| `len(v)`, `iter(v)` | Position count and an iterator over values |

For name collisions and repeated positions see [naming](../naming.md) and
[indexing rules](../indexing.md).

```python
from serif import Table

t = Table({"Price ($)": [4, None, 7], "qty": [2, 1, 3]})
assert list(t[t.price > 4].qty) == [3]
assert t[0, "Price ($)"] == 4
assert list(t[:, 1]) == [2, 1, 3]
```

## Assignment

Write to a standalone vector via `v[i] = value`. Write to a table via
`t[i, "x"] = value`, `t[mask, "x"] = value` or `t.x = replacement`.
Writing to the read-out column with `t.x[i] = value` raises.

On a Table, `>>=` appends columns and `<<=` appends rows in place.
All aliases see the change. Use `t = t >> other` or `t = t << other` to
bind a new Table and leave the original alone. Arithmetic assignment
to a column like `t.x += 1` calls the table's setter.

```python
from serif import Table

t = Table({"x": [1, 2]})
original = t
t >>= {"y": t.x * 10}
assert t is original
assert original.column_names() == ["x", "y"]
t <<= Table({"x": [3], "y": [30]})
assert len(original) == 3

same_table = t
previous = t.x
t.x += 1
assert list(same_table.x) == [2, 3, 4]
assert list(previous) == [1, 2, 3]
```

See [mutation](../mutation.md) for batch writes and frozen objects.

## Calculations

| Operation | Spelling |
|---|---|
| Elementwise arithmetic | `+`, `-`, `*`, `/`, `//`, `%`, `**` |
| Unary operations | `+v`, `-v`, `abs(v)` |
| Elementwise comparison | `==`, `!=`, `<`, `<=`, `>`, `>=` |
| Boolean logic or integer bit operations | `&`, `\|`, `^`, `~` |
| Dot or matrix product | `a @ b` |

Use scalar operands or compatible dimensions and types. Missing inputs
generally propagate. Boolean operations use [three-valued logic](../null-semantics.md).
Parenthesize comparisons before combining masks. A Vector or Table as a
single truth value raises. Choose `any()`, `all()` or a length check.

```python
from serif import Vector

v = Vector([1, 2, 3])
assert list(v[(v > 1) & (v < 3)]) == [2]
assert v @ v == 14
```
