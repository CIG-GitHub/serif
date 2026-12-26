# Performance & Complexity

## Optional acceleration
- Serif has no required dependencies. When NumPy is installed, fixed-width
  operations work directly over Serif's existing numeric and byte-mask
  buffers. When PyArrow is installed, it accelerates variable-width string
  work and Parquet decoding that NumPy cannot naturally express.
- Accelerators are opportunistic and per-operation. Exact operations either
  return the pure Serif result or decline; null behavior, errors, schemas, and
  surfaced Python scalar types do not change. Floating-point reductions may
  differ in their final rounding within the bounds pinned by the conformance
  suite.

## CSV ingestion

The general reader uses Python's strict CSV parser, collects rows in
blocks and determines types across each whole column. A late identifier
can therefore preserve the original spelling of earlier fields. With
Rust installed, dense columns of signed 64-bit integers can go directly
from decoded fields to numeric storage.

For seekable UTF-8 files with a header, comma delimiter and inference
enabled, Serif can also read complete blocks of plain integer records
directly. If any block contains quotes, blanks, leading-zero identifiers,
uneven rows or other unsupported fields, it discards the partial result
and restarts the general reader from the beginning. A late fallback can
therefore cost an extra pass over the file. Caller-provided streams always
use the general reader and never require a rewind.

## String operations

- For an ASCII column, `lower()` and `upper()` transform the entire byte
  buffer at once. Row boundaries and missing values stay in place. A
  non-ASCII column uses Python's Unicode case rules for each string.
- With Rust installed, `startswith(prefix)`, `endswith(suffix)` and
  `split(separator)` can read unmasked UTF-8 columns directly. These paths
  accept one positional string. Each split still produces a Python list.
  Null masks, tuple prefixes, start/end positions, whitespace splitting
  and split limits use Python's regular string methods.

## Indexing
- **Slices:** O(k) where k is slice length
- **Boolean masks:** O(n) scan + O(m) result construction
- **Subscript lists** (`v[[1,5,9]]`): O(k) but **not recommended** for large vectors (emits warning)

## Parquet reads
- `read_parquet()` initially reads only file metadata; `len`, `shape`, column
  names, and `t._` do not decode column data.
- Accessing one column reads and caches that column only.
- `t[mask]` carries the concrete mask into unread columns. Entire row groups
  with no selected rows are skipped; partially selected groups are decoded
  one column at a time and only survivors enter the resulting Vector.
- The source file must remain readable and unchanged until the deferred table
  latches. If it changes, serif raises instead of mixing snapshots.

## Joins
- `inner_join`, `left_join`, `full_join`: O(n + m) hash table construction + lookups
- Multi-key joins use Python tuple keys by default. For unmasked int64
  columns, the optional Rust backend can encode each tuple as one integer
  using the same per-column ranges on both sides. This costs one extra
  64-bit integer per input row. If the product of the ranges exceeds
  `i64::MAX`, Serif falls back to tuple keys. Duplicate-key errors also
  use the Python path so the diagnostic names the original tuple.

## Aggregations

Rust can group composite keys made of native int64 and UTF-8 columns for
numeric aggregations, windows and row deduplication. Dense integers keep
their values. For each string or masked integer column, a temporary
dictionary assigns codes to distinct known values and reserves zero
for missing values. Thus two rows with keys `(None, 1)` group together
but remain distinct from `("", 1)` and `(None, 2)`.

The codes exist only during the operation. If the combined key range
cannot fit in the checked encoding, Serif falls back to tuple keys.
Joins keep their separate rule that missing keys never match.

- `aggregate()`: O(n) partition build + O(groups × agg_cost)
- `window()`: O(n) partition build + O(n) result expansion

## General Operations
- **Copy-on-write:** Mutations rebuild the vector's storage with O(n) copy cost; other vectors sharing the old storage are unaffected

## Rule of Thumb
Vector handles **10K–1M rows** comfortably in pure Python and can extend that
range substantially when an optional accelerator matches the workload. Serif
still optimizes for modeling-scale, interactive work rather than replacing a
distributed or out-of-core engine.

## Performance Profile
- **Sweet spot:** Modeling-scale data (thousands to low millions of rows)
- Optimized for **workflow velocity**, not raw compute throughput
- Optional accelerators operate behind the same Vector and Table semantics

