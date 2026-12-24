# Serif API reference

[All documentation](../README.md) · [Quickstart](../../README.md#quickstart)

Use the links below to find a call, or start with the
[coffee sales tutorial](../tutorials/coffee-sales.md) for a complete example.
Each Python block in this reference runs independently.

## Construction

| Entry point | Use it to |
|---|---|
| [`Vector`](construction.md#vector) | Build a one-dimensional sequence from values. |
| [`Schema`](construction.md#schema) | Specify a column's Python type and whether it accepts `None`. |
| [`Vector.filled`](construction.md#vectorfilled) | Repeat one value a fixed number of times. |
| [`Table`](construction.md#table) | Build a table from named columns, vectors or rows. |

## [Vector](vector.md)

- [Inspect values and shape](vector.md#inspection) or [name, copy and freeze a Vector](vector.md#names-copies-and-freezing).
- [Convert values](vector.md#conversion), [handle missing values](vector.md#missing-values) or [test membership and types](vector.md#membership-and-types).
- [Sort and find distinct values](vector.md#ordering-and-uniqueness), [shift bits](vector.md#bit-shifts) or [reduce a Vector](vector.md#reductions).

## [Table](table.md)

- [Inspect rows and columns](table.md#inspection), [copy or edit a Table](table.md#copying-and-editing) or [rename and drop columns](table.md#column-layout).
- [Sort or deduplicate rows](table.md#row-operations), [transform cells](table.md#cell-operations) or [summarize columns](table.md#column-reductions).
- [Join tables](table.md#joins), [aggregate groups or calculate windows](table.md#groups-and-windows) or [convert and save data](table.md#export-and-parquet).

## Typed vectors

- [Strings](typed.md#strings), [categories](typed.md#categories) and [dates](typed.md#dates).
- [Numeric attributes](numeric.md#direct-attributes), [math reductions](numeric.md#math-reductions), [elementwise math](numeric.md#elementwise-math) and [statistics](numeric.md#statistics).

## Operations

In these examples, `v` is a Vector and `t` is a Table.

| Look up | See |
|---|---|
| `v[i]`, `t[mask]`, `t[rows, cols]` | [Indexing](operators.md#reading-and-filtering) |
| `v + 1`, `a @ b`, Boolean masks | [Calculations](operators.md#calculations) |
| `t.price`, `t["price ($)"]`, duplicate names | [Naming](../naming.md) |
| `t >> other`, `t << other` | [Adding columns and appending rows](operators.md#combining-data) |
| `t[i, "price"] = value`, `t.batch()` | [Mutation](../mutation.md) and [aliasing](../aliasing.md) |
| `v.is_na()`, `v.fillna(value)`, comparisons with `None` | [Missing values](../null-semantics.md) |
| `v.sum()`, `v.count()`, `v.all()` | [Reductions and missing values](../null-semantics.md#aggregations) |
| `t.left_join`, `t.aggregate`, `t.window` | [Joins, groups and windows](../joins-aggregations.md) |
| `read_csv`, `read_parquet`, `write_parquet` | [File functions](io.md) |
| `set_repr_rows` | [Display](#display) |
| Errors and warnings | [Exception types](#exceptions-and-warnings) |

## Display

`set_repr_rows(n)` sets the default total row budget for table previews.
`set_repr_rows(None)` restores the default. This changes subsequent displays,
not the underlying rows. See [representation rules](../repr.md).

## Exceptions and warnings

Catch `SerifError` for the library exception family or use a narrower type.
Each specialized error also inherits the corresponding Python exception.

| Name | Python base | Typical cause |
|---|---|---|
| `SerifKeyError` | `KeyError` | Missing or ambiguous column |
| `SerifIndexError` | `IndexError` | Position out of range |
| `SerifTypeError` | `TypeError` | Incompatible operand or invalid argument type |
| `SerifValueError` | `ValueError` | Mismatched lengths or invalid value |
| `SerifEmptyReductionWarning` | `UserWarning` | No known values for `all()` or `any()` |

The warning is separate from `SerifError`. Python exceptions can also
propagate from scalar operations. See [exception handling](../exceptions.md).

[Back to documentation](../README.md)
