# Doctrine audit

Run `python -m pytest` in each environment from the test workflow.
The matrix covers all eight combinations of Rust, NumPy and PyArrow.
The cases below are evidence for particular contracts. They do not
establish equivalence for arbitrary user code or every file format.

## Regression map

All rows have examples in `tests/test_doctrine_audit.py`. The named
companion suites live in `tests/` and use the `test_` prefix.

| Surface | Independent check and companion suites |
| --- | --- |
| Arithmetic and comparison | Compare Boolean arithmetic and unary results to Python, including scalar types. `True + True` produces integer 2. `abs(3+4j)` produces float 5.0. Negative integer exponents can yield floats and fractional powers can yield complex values. `accel_ops`, `accel_rust_int`, `accel_arrow_arith`, `accel_arrow_div`, `arithmetic_edges` and `lossless_promotion` cover signed limits, reflected operations, division and mixed comparisons. |
| Masks and nulls | `None & False` in a Boolean vector lane settles to False. `None | True` settles to True. `accel_logical`, `null_semantics`, `is_in`, `selector_validation` and `deferred_mask` cover truth tables, warnings, lengths and masked writes. |
| Relations | A nested loop checks composite keys, omitted null matches, multiplicity and order. A foreign vector of matching length is positional. The audit checks group order and broadcasts by source row. See `join_key_identity`, `accel_unique_join`, `accel_rust_join`, `table_sort`, `accel_rust_sort` and `aggregate_window`. |
| Equality | Explicit object storage keeps original objects and uses Python container equality. True and 1 share a key. Two references to one NaN can match by identity. Native float lanes have no persistent object identity and float join keys raise. Lists support membership and unique but cannot be hash keys. See `categorical`, `to_object`, `temporal_unique`, `accel_is_in` and `accel_string_group`. |
| Statistics and callbacks | Drop incomplete pairs together. Singleton sample variance is None. A constant input raises for correlation. Empty grouped input calls no callbacks. Known vector transforms such as `unique` cannot serve as scalar reducers, even with zero groups. Custom callback result shape can only be checked when called. See `vector_statistics`, `accel_statistics`, `empty_aggregate_schema`, `empty_window_schema` and `aggregate_blocks`. |
| Temporal and files | See the boundaries below and `temporal_storage`, `temporal_compare`, `parquet`, `parquet_foreign`, `parquet_arrow` and `parquet_deferred` for pre-epoch dates, ticks, precision, metadata, dictionaries, chunks, unsupported types and truncation. |
| Lazy ownership | Replacing a partially read file must fail on each outstanding read. Already materialized values stay available. See `batch_snapshots`, `deferred_mask`, `parquet_deferred`, `freeze` and `mutation_doctrine`. |
| Public contract | The audit runs the README Python examples in order with a temporary CSV. See the inventory below, `table_vector_surface`, `dtype_capabilities`, `exceptions` and `repr_edges`. |

The public addition test enables one backend at a time. It records a
successful kernel return, forces a decline, checks overflow fallback and
compares results, scalar types, metadata, warnings and source state.
The dedicated backend suites cover other kernels. A skipped backend is
not evidence that its implementation ran.

## File boundaries

- Parquet writes naive datetimes as local microsecond timestamps with
  `isAdjustedToUTC=false`. An aware value or `datetime(2024, 11, 3, 1, 30, fold=1)`
  raises before replacement. Convert explicitly to the intended wall time.
  A logical timestamp marked UTC-adjusted or missing its adjustment flag
  raises on read. Older Serif files carrying only legacy TIMESTAMP_MICROS
  or TIMESTAMP_MILLIS still decode as naive epoch offsets. Those files
  cannot distinguish a local time from an instant.
- Decimal128 uses a common scale and at most 38 digits. A column containing
  `Decimal('0.00001')` needs at least precision 5 and scale 5. Reading or
  writing it must not depend on the active Decimal precision. Parquet
  preserves numeric value, not individual trailing zeros or the sign of zero.
  Explicit fixed-scale DecimalStorage construction retains half-even rounding.
- Arrow dictionary pages encode transport. Only decoded labels survive,
  without an inferred category order. A pure reader may reject encodings
  it does not implement. A transport rejection cannot justify a different
  value for a supported encoding.

## Public surface inventory

Grouped by behavior for Vector and Table, including reflected operators.
The typed accessors have their own capability, string, date, math and
statistics suites.

| Family | Members and checks |
| --- | --- |
| Construction and metadata | `schema`, `shape`, `ndims`, `vector_name`, `table_name`, `column_names`, `cols`, `_`, length, iteration, truth and repr. `Vector.filled(0, 3)` has shape (3,) and ndims 1. Table.filled raises because column layout is unspecified. |
| Selection and ownership | Subscription, assignment, dot lookup, copy, alias, freeze, frozen, batch, rename_columns, drop, T, to_dict, cast and to_object. Freeze is shallow. A nested list can still change. A batch keeps earlier successful writes when a later statement raises. |
| Missingness and ordering | fillna, dropna, is_na, is_type, is_in, unique, coalesce and sort_by. `v.coalesce(w)` takes the first known value at each position. Tables align coalesce by position. `t.sort_by('k')` and `v.sort_by()` preserve ties. |
| Operators | Unary plus, minus, abs and invert. Comparisons, arithmetic, floor division, modulo, powers, logical and bitwise operations, shifts, bit_lshift, bit_rshift, matrix product and reflected forms. See `pyvector_math`, `table_arithmetic_naming`, `table_compose` and the arithmetic suites above. |
| Reductions and relations | min, max, first, last, sum, constant, all, any, mean, stdev, count, inner_join, left_join, full_join, aggregate and window. Positional picks keep nulls. Ordinary floating reductions can differ under cancellation. Use `v.math.fsum()` for high-accuracy summation. |
| Files | read_csv, read_parquet, write_parquet, `t.to_parquet(path)` and `Table.from_parquet(path)`. See also `csv` and `result_contracts`. |

## Review checklist

- [ ] Verify the compiled Rust jobs and platform matrix in CI.
- [ ] Decide whether to require explicit opt-in for legacy timestamp files.
- [ ] Decide whether same-length foreign bound reducers should continue to
  align by position. This is currently supported and tested.
- [ ] Keep the documented numerical tolerance and shallow ownership exceptions
  visible when adding kernels. The high-accuracy Rust reduction is separate work.
