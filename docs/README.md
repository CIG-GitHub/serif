# Serif documentation

## Getting started

[Install Serif](../README.md#installation), then choose a starting point.

- **[Quickstart](../README.md#quickstart)** — try short examples of vectors, tables and file I/O.
- **[Which coffee shop sold more?](tutorials/coffee-sales.md)** — follow a five-minute analysis from a CSV to a corrected sales report.
- **[Serif vs Python](serif-vs-python.md)** — check where Serif differs from familiar Python behavior.

## How to work with data

| I want to… | Start here |
|---|---|
| Read a CSV or save a table | [CSV and Parquet](../README.md#csv-and-parquet) |
| Find a column with spaces or punctuation in its name | [Dot access and original names](naming.md#table) |
| Select rows and columns together | [Two-axis indexing](indexing.md#23-two-axis-indexing) |
| Filter rows when the mask contains `None` | [Filtering and assignment](null-semantics.md#filtering-and-assignment) |
| Find or replace missing values | [Explicit null tools](null-semantics.md#explicit-null-tools) |
| Add columns or append rows with `>>` and `<<` | [Table operators](gotchas.md#-and--build-tables) |
| Change a cell or replace a column | [Writing through the table](mutation.md#what-works) |
| Join two tables | [Join types and examples](joins-aggregations.md#joins) |
| Check whether join keys must be unique | [Cardinality expectations](joins-aggregations.md#cardinality-expectations) |
| Calculate one total per group | [Group and summarize](joins-aggregations.md#aggregate-group-and-summarize) |
| Repeat a group total on each row | [Window example](reference/table.md#groups-and-windows) |

## Reference

**[API reference](reference/README.md)** — signatures, results and runnable examples.

[Table](reference/table.md) · [Construction and Schema](reference/construction.md) · [Vector](reference/vector.md) ·
[Operators](reference/operators.md) · [Strings, categories and dates](reference/typed.md) ·
[Math and statistics](reference/numeric.md) · [File functions](reference/io.md)

### Detailed guides

- [Indexing](indexing.md) and [naming](naming.md) cover selectors, column names and duplicates.
- [Missing values](null-semantics.md) covers comparisons, Boolean logic and reductions.
- [Table and Vector display](repr.md) explains how to read the preview.
- [Exceptions](exceptions.md) and [common surprises](gotchas.md) help diagnose unexpected results.
- [Performance](performance.md) covers operation costs and optional accelerators.

## Understanding Serif

- [The table model](table-model.md) and [why Table is a Vector](table-is-a-vector.md) explain how rows and columns fit together.
- [Mutation](mutation.md) and [aliasing](aliasing.md) explain which objects see an edit and why a previously read column keeps its value.
- [Design philosophy](design-philosophy.md) explains how Serif handles ambiguity.

## Contributing

Start with the [contribution guidelines](../CONTRIBUTING.md) and [development setup](development.md).
Use the [design invariants](invariants.md) to check expected behavior.
For background on past decisions, see the [doctrine audit](doctrine-audit.md),
[refactoring plan](refactoring-plan.md) and [public API inventory](development/api-inventory.md).
