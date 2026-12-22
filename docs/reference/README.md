# Serif API reference

[All documentation](../README.md) · [Quickstart](../../README.md#quickstart)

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

## Operations

In these examples, `v` is a Vector and `t` is a Table.

| Look up | See |
|---|---|
| `v[i]`, `t[mask]`, `t[rows, cols]` | [Indexing](../indexing.md) |
| `t.price`, `t["price ($)"]`, duplicate names | [Naming](../naming.md) |
| `t >> other`, `t << other` | [Adding columns and appending rows](../gotchas.md#-and--build-tables) |
| `t[i, "price"] = value`, `t.batch()` | [Mutation](../mutation.md) and [aliasing](../aliasing.md) |
| `v.is_na()`, `v.fillna(value)`, comparisons with `None` | [Missing values](../null-semantics.md) |
| `v.sum()`, `v.count()`, `v.all()` | [Reductions and missing values](../null-semantics.md#aggregations) |
| `t.left_join`, `t.aggregate`, `t.window` | [Joins, groups and windows](../joins-aggregations.md) |
| `read_csv`, `read_parquet`, `t.to_parquet` | [CSV and Parquet](../../README.md#csv-and-parquet) |
| `set_repr_rows` | [Table and Vector display](../repr.md) |
| Errors and warnings | [Exceptions](../exceptions.md) |
