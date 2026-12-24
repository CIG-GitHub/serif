# Table

[API reference](README.md) · [Constructor](construction.md#table) · [Vector](vector.md) · [Operators and indexing](operators.md) · [File functions](io.md)

A Table holds equal-length columns. Each column is a Vector with its own
schema. In the examples below, `t` is a Table.

| Task | Members |
|---|---|
| [Inspect rows and columns](#inspection) | `shape`, `ndims`, `_`, `schema`, `column_names`, `cols` |
| [Name, copy or edit](#copying-and-editing) | `table_name`, `alias`, `copy`, `freeze`, `frozen`, `batch` |
| [Change the layout](#column-layout) | `rename_columns`, `drop`, `T` |
| [Sort or filter rows](#row-operations) | `sort_by`, `unique`, `dropna` |
| [Transform cells](#cell-operations) | `cast`, `to_object`, `is_na`, `is_type`, `is_in`, `fillna`, `coalesce`, `bit_lshift`, `bit_rshift` |
| [Summarize columns](#column-reductions) | `first`, `last`, `count`, `min`, `max`, `sum`, `mean`, `stdev`, `all`, `any` |
| [Match rows across tables](#joins) | `inner_join`, `left_join`, `full_join` |
| [Summarize groups](#groups-and-windows) | `aggregate`, `window`, `constant` |
| [Convert or save](#export-and-parquet) | `to_dict`, `to_parquet`, `from_parquet` |

## Inspection

| Expression | Result |
|---|---|
| `len(t)`, `t.shape`, `t.ndims()` | Row count, `(rows, columns)` and `2`, respectively. |
| `t._` | Display of column accessors, types and original names where needed. Reads metadata only. |
| `t.column_names()` | List of original labels in order, including duplicates and `None` for unnamed columns. |
| `t.cols(key=None)` | Tuple of all columns. An integer selects one Vector, including negative positions. A slice returns a tuple. |
| `t.schema()` | The table-level schema, normally `None`. Use `t.cols(i).schema()` for a column's type and nullability. |
| `for row in t` | Distinct read-only rows from a snapshot taken when iteration starts. |

```python
from serif import Table

t = Table({"price ($)": [3, 5, 2], "units": [2, 1, 4]})
assert t.shape == (3, 2)
assert t.column_names() == ["price ($)", "units"]
assert list(t.price) == [3, 5, 2]
assert list(t.cols(-1)) == [2, 1, 4]
assert list(t[0]) == [3, 2]
```

`t[0]` reads a row. `t.cols(0)` reads a column. An out-of-range column
position raises `SerifIndexError`. A Boolean or string passed to `cols`
raises `SerifTypeError`. Use `t["price ($)"]` for a name. Missing or
ambiguous names raise `SerifKeyError`.

Use `len(t) > 0` to check for rows. `bool(t)` raises `SerifTypeError`.
See [indexing](../indexing.md) and [naming](../naming.md).

## Copying and editing

| Expression | Effect |
|---|---|
| `t.table_name` | Read or assign the table's label. Assign `None` to clear it. `t.vector_name` raises `AttributeError`. |
| `t.alias(new_name)` | Rename the table in place and return the same object. Column names stay unchanged. |
| `t.copy(new_values=None, name=...)` | Make an independent, mutable copy. Omit `name` to keep the table name or pass `name=None` to clear it. |
| `t.freeze()` | Permanently prevent writes, renames and batch edits. Return the same Table. |
| `t.frozen` | Read-only Boolean indicating whether the Table is frozen. |
| `t.batch()` | Return a context manager for repeated edits to this Table. |

The inherited `copy` method builds a Table from a nonempty sequence of
columns. If you pass replacement values, their shape determines the
result as in [Vector construction](construction.md#vector). One edge case
is `Table().copy()`, which returns an empty Vector. Use `Table()` for a
new zero-column Table.

### Writing through the table

Assign cells through the table. Assigning a Vector or iterable to an
existing column such as `t.units` replaces that column and keeps its
original label. A length mismatch raises `SerifValueError`. Assigning a
new attribute raises `AttributeError`. Use `t >> {"total": t.units * 3}`
to build a Table with an additional column.

```python
from serif import Table

t = Table({"units": [2, 1, 4]}, name="sales")
original = t.copy().freeze()
previous = t.units
t[0, "units"] = 3
assert list(previous) == [2, 1, 4]
assert list(original.units) == [2, 1, 4]
assert list(t.units) == [3, 1, 4]
```

### Batch edits

Outside a batch, `t.units[0] = 3` raises `SerifTypeError`. Inside a batch,
columns obtained through the active scope accept direct writes. Columns
read before entry keep their earlier values.

```python
from serif import Table

t = Table({"units": [2, 1, 4]})
with t.batch() as edit:
    assert edit is t
    for i in (0, 2):
        edit.units[i] += 1
assert list(t.units) == [3, 1, 5]
```

Column references become read-only on exit. **An exception leaves completed
writes in place.** Nesting batches on the same table or freezing it inside
a batch raises `SerifValueError`. Editing a frozen Table raises
`SerifTypeError`. See [mutation](../mutation.md) and [aliasing](../aliasing.md).

## Column layout

These operations return new Tables with `table_name` set to `None`.

- **`t.rename_columns(mapping)`** maps an original name, alias or zero-based
  non-negative column position to a new label. All keys resolve against
  the original layout, so a single mapping can swap names. Use positions
  to distinguish duplicate labels.
- **`t.drop(*names)`** removes named columns. Pass separate names or one
  list or tuple of names. The other columns stay in source order.
- **`t.T`** transposes a Table of shape `(r, c)` to `(c, r)`. Each source
  row becomes an unnamed column whose type is inferred from its values.

```python
from serif import Table

t = Table({"a": [1, 2], "b": [3, 4], "c": [5, 6]})
swapped = t.rename_columns({"a": "b", "b": "a"})
assert swapped.column_names() == ["b", "a", "c"]
assert list(swapped.a) == [3, 4]
assert t.drop("b").column_names() == ["a", "c"]
assert t.T.shape == (3, 2)
assert list(t.T.cols(0)) == [1, 3, 5]
```

Missing or ambiguous names and invalid rename positions raise
`SerifKeyError`. A Boolean rename key raises `SerifTypeError`. Targeting
one column twice in a rename raises `SerifValueError`.

A Table with rows needs at least one column. Dropping its last column
or transposing a Table with columns but no rows raises `SerifValueError`.

## Row operations

**`t.sort_by(by, reverse=False, na_last=True)`** returns a new Table with
all columns reordered together. Ties keep their source order. The result
keeps the column names and schemas and has no table name.

| Argument | Accepted values |
|---|---|
| `by` | Column name, row-aligned Vector, or a nonempty list or tuple of these. The first key has highest priority. Categorical keys follow category order. |
| `reverse` | One Boolean for all keys, or a list or tuple of Booleans, one per key. `True` means descending. |
| `na_last` | One Boolean for all keys. `False` puts missing values first, independently of direction. |

Empty key lists, wrong key lengths and mismatched direction counts raise
`SerifValueError`. Invalid key types or non-Boolean flags raise `SerifTypeError`.

**`t.unique()`** keeps the first occurrence of each distinct whole row.
**`t.dropna()`** keeps only rows with no `None` in any column. Both return
new Tables in source order and preserve the table name.

```python
from serif import Table

t = Table({"shop": ["B", "A", "A", "B"], "units": [2, None, 5, 2]})
ordered = t.sort_by(["shop", "units"], reverse=[False, True])
assert list(ordered.units) == [5, None, 2, 2]
assert list(t.unique().units) == [2, None, 5]
assert list(t.dropna().units) == [2, 5, 2]
```

## Cell operations

These methods return a new Table with the same shape, table name and
column names. Each column follows the corresponding [Vector rules](vector.md).

| Method | Result |
|---|---|
| `t.cast(target_type)` | Convert known values in every column using a type or callable. Conversion failures raise `SerifValueError`. |
| `t.to_object()` | Keep the values and give every column kind `object`. |
| `t.is_na()` | Boolean cells marking `None`. |
| `t.is_type(types)` | Boolean cells from `isinstance` with a type or tuple of types. |
| `t.is_in(members)` | Test every cell against the same iterable. Missing cells yield `None` unless the members include `None`, in which case they yield `True`. |
| `t.fillna(value)` | Replace missing cells with one scalar. Every typed column must accept the replacement, even if complete. |
| `t.coalesce(*others)` | At each cell, take the first known value across the input Tables, starting with `t`. A cell missing throughout stays `None`. |
| `t.bit_lshift(other)`, `t.bit_rshift(other)` | Shift each integer column by a scalar count or the same row-aligned sequence of counts. |

**`coalesce` pairs columns by position.** The first Table supplies the
labels, even when the fallback uses different names.

```python
from serif import Table

t = Table({"sold": [2, None], "returned": [None, 1]})
backup = Table({"estimate": [8, 3], "adjustment": [0, 4]})
assert t.coalesce(backup).to_dict() == {"sold": [2, 3], "returned": [0, 1]}
assert t.is_na().to_dict() == {"sold": [False, True], "returned": [True, False]}
```

Omitting the fallback or supplying a different shape raises `SerifValueError`.
A non-Table fallback or incompatible column kinds raise `SerifTypeError`.
For a repeated value at construction, use [`Vector.filled`](construction.md#vectorfilled)
for each column. `Table.filled(value, length)` raises `SerifTypeError`.

## Column reductions

A reduction returns a Vector with one value per column in column order.
Each column must support the operation. Select the relevant columns first
when working with mixed types.

| Methods | Result per column |
|---|---|
| `t.first()`, `t.last()` | Value at the first or last position, including `None`. Empty columns yield `None`. |
| `t.count()` | Number of known values. Use `len(t)` for the row count. |
| `t.min()`, `t.max()`, `t.sum()`, `t.mean()`, `t.stdev(population=False)` | Reduce the known values using the corresponding Vector method. |
| `t.all(warn_on_empty=True)`, `t.any(warn_on_empty=True)` | Test known values for truth. A column with no known values yields `True` or `False`, respectively, and warns by default. |

```python
from serif import Table

t = Table({"sold": [2, 3], "returned": [None, 1]})
assert list(t.first()) == [2, None]
assert list(t.count()) == [2, 1]
assert list(t.sum()) == [5, 1]
```

See [Vector reductions](vector.md#reductions) and [missing values](../null-semantics.md#aggregations).

## Joins

Each join returns a new Table. Pass the right-hand Table as `other`.

| Signature | Rows retained |
|---|---|
| `t.inner_join(other, left_on, right_on, expect_left_unique=False, expect_right_unique=True)` | Matching pairs only. |
| `t.left_join(other, left_on, right_on, expect_left_unique=False, expect_right_unique=True)` | Every left row, with `None` for missing right values. |
| `t.full_join(other, left_on, right_on, expect_left_unique=False, expect_right_unique=False)` | Matching pairs and unmatched rows from either side. |

**Keys.** Each side accepts a column name, a Vector aligned to that side's
rows or a nonempty list of these. Lists pair by position. Corresponding
typed keys must have the same kind. Supported kinds are `int`, `str`,
`bool`, `date`, `datetime` and `object`. Values must be hashable.
Float columns are invalid join keys.

**Duplicates and missing keys.** A key containing `None` never matches
and is excluded from uniqueness checks. A `True` uniqueness flag rejects
repeated keys on that side, including keys with no match. To allow several
right matches per left row in a left or inner join, pass
`expect_right_unique=False`.

```python
from serif import Table

orders = Table({"id": [2, 1, 2], "units": [4, 3, 1]})
shops = Table({"id": [2, 3], "shop": ["North", "West"]})
joined = orders.left_join(shops, left_on="id", right_on="id")
assert joined.column_names() == ["id", "units", "shop"]
assert list(joined.shop) == ["North", None, "North"]
assert list(orders.full_join(shops, "id", "id").id) == [2, 1, 2, 3]
```

**Output order.** Left rows keep their order. Each match follows right
row order. Full joins append unmatched right rows in right row order.
Left columns come first. A pair of actual, same-named key columns shares
one output column when the pairing is unambiguous. A copied or computed
Vector supplies matching values only. See [which keys appear in the result](../joins-aggregations.md#which-keys-appear-in-the-result).

**Errors.** Invalid key counts, lengths or uniqueness violations raise
`SerifValueError`. Unsupported or mismatched kinds, unhashable values and
non-Boolean uniqueness flags raise `SerifTypeError`. Missing or ambiguous
column names raise `SerifKeyError`.

## Groups and windows

Both methods return a new Table containing the grouping keys followed by
the requested results. To keep all original columns alongside a window
result, add the calculated column with `>>`.

| Signature | Output rows |
|---|---|
| `t.aggregate(groupby=None, aggregations=None)` | One per group in first-appearance order. Omit `groupby` for a single whole-table group. |
| `t.window(groupby, aggregations=None)` | One per input row in source order. Each row receives its group's result. |

Use a column name, a row-aligned Vector or a list of keys for `groupby`.
Rows with matching keys group together, including matching `None`
components. Unnamed keys receive available labels such as `key` and `key2`.

```python
from serif import Table

t = Table({"shop": ["B", "A", "B"], "units": [2, 3, 5]})
totals = t.aggregate("shop", {"total": t.units.sum, "rows": len})
assert totals.to_dict() == {"shop": ["B", "A"], "total": [7, 3], "rows": [2, 1]}

by_row = t.window("shop", {"total": t.units.sum})
assert by_row.to_dict() == {"shop": ["B", "A", "B"], "total": [7, 3, 7]}
report = t >> {"shop_total": by_row.total}
assert report.column_names() == ["shop", "units", "shop_total"]
assert t.aggregate({"total": t.units.sum}).total[0] == 10
```

### Specifying calculations

Pass a dictionary mapping output labels to calculations. With grouping
keys alone, the result contains just the keys. For a whole-table summary,
pass the dictionary as the sole argument to `aggregate`. Calling
`t.aggregate()` without keys or calculations raises `SerifValueError`
because a single result row needs at least one column.

- **Bound method.** Pass `t.units.sum` without parentheses. Serif calls it
  on the values for each group. Bind it to the same row order you group.
- **Callable.** A function such as `len` receives the group's Table and
  returns one scalar. `len` includes rows with missing values.
- **Constant.** `t.constant(value, *, dtype=None, nullable=None)` builds a
  reducer that emits the same value per group. Supply a Python type or
  [Schema](construction.md#schema) to declare the result type.
- **Multiple columns in `aggregate`.** A bound method on a Table selection
  produces one result per selected column. The dictionary key prefixes
  each source label directly. Include any desired separator in the prefix.

```python
from serif import Table

t = Table({"shop": ["B", "B", "A"], "day": [2, 1, 1], "units": [8, 5, 3]})
ordered = t.sort_by("day")
latest = ordered.aggregate("shop", {"last_": ordered["day", "units"].last})
assert latest.column_names() == ["shop", "last_day", "last_units"]
assert list(latest.last_units) == [8, 3]
```

Duplicate output names and misaligned key or reducer lengths raise
`SerifValueError`. Returning a Vector from a callback or using a
multi-column reduction in `window` raises `SerifTypeError`.

On empty input, grouped aggregation and windows have zero rows. A
whole-table aggregation with calculations still produces one row.
See [joins and aggregations](../joins-aggregations.md) for more examples.

## Export and Parquet

- **`t.to_dict()`** returns a dictionary of Python lists in column order.
  Original names become keys. An unnamed column at position `i` gets
  `col{i}_`, starting at `col0_`. Duplicate export keys raise
  `SerifValueError`, including collisions with generated keys. Unhashable
  labels raise `SerifTypeError`. The dictionary omits schema and table metadata.
- **`t.to_parquet(path)`** writes the Table to a Parquet file, replacing an
  existing destination on success. Returns `None`.
- **`Table.from_parquet(path)`** returns a Table. Serif reads file metadata
  first and loads individual columns as needed.

See [CSV and Parquet](../../README.md#csv-and-parquet) for file examples.
