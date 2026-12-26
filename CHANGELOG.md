# Changelog

## 0.4.1 – 2026-12-26

Serif 0.4.1 restores in-place Table appends, fixes construction and copy
edge cases, and reduces the cost of grouping, editing and storing data.

### Compatibility notes

- `t >>= columns` and `t <<= rows` now mutate the Table. Other references
  to `t` see the changes, and frozen Tables reject both operations. To keep
  the original Table unchanged, use `t = t >> columns` or `t = t << rows`.
  Previously captured columns and rows remain stable snapshots.
- `Vector(...)` raises `TypeError` for unexpected keywords. Remove any
  previously ignored `typesafe=True` argument and use `dtype=int` or an
  explicit `Schema` to specify the desired type and nullability.
- `Vector.filled(None, n, typesafe=True)` raises `SerifTypeError` for
  positive lengths. Omit `typesafe=True` to create a nullable Vector.
  Zero-length fills remain valid.
- `Table().copy()` now returns a Table with shape `(0, 0)`. Use `Vector()`
  for an empty one-dimensional result.

### Performance

- Rust accelerates joins on compatible composite integer keys, grouped
  numeric reductions, window broadcasts and `Table.unique()`. Grouping
  and deduplication also support composite keys with nullable integers
  and UTF-8 strings. Null keys still group together and never match in joins.
- Compatible numeric, Boolean and temporal edits copy typed buffers
  directly, avoiding conversion of unchanged values to Python objects.
- Categorical codes use one byte per value for up to 256 labels and two
  for up to 65,536. Larger category lists use four or eight bytes.
- Faster CSV ingestion preserves whole-column inference. String operations
  include faster prefix and suffix checks, literal splitting and ASCII
  case conversion.

### Documentation

- Documented the [recursive Vector and Table algebra](docs/invariants.md#recursive-algebra)
  and how to use [high-accuracy sums](docs/reference/numeric.md#choosing-a-sum)
  with groups and windows.

## 0.4.0 – 2026-12-24

Serif now catches ambiguous column references, conflicting edits and
lossy numeric conversions earlier. This release also speeds up filtering,
joins and reductions and adds a [public API reference](docs/reference/README.md).

When upgrading from 0.3.2, check code that selects columns by alias,
passes integers as flags or mixes large integers with floats. The
breaking changes below include migration examples.

### Breaking Changes

- Parquet rejects timezone-aware datetimes, fold=1 and UTC-adjusted
  logical timestamps. New naive timestamps explicitly carry local time
  semantics. Legacy converted-type-only files keep their existing reading.
- Empty grouped results reject known vector transforms as scalar reducers.
- Empty vectors report shape `(0,)` and display their dtype. Columns without
  a schema display as `untyped`. String values are quoted and escaped,
  finite floats retain round-trip precision, and odd preview limits show
  the extra head row.
- `read_csv` now uses strict CSV parsing and rejects inferred floats that
  overflow to infinity or underflow from a nonzero value to zero. The
  `has_header` and `infer` flags require booleans. Use `infer=False` to keep
  decoded fields as text, including whitespace and empty strings.
- Results with rows and zero columns now raise `SerifValueError` to avoid
  silently losing rows, including when projecting away the last column.
- Grouped aggregations and windows reject duplicate output labels before
  running callbacks. Only unnamed keys get generated names. Passing two
  aggregation mappings to `aggregate` also raises.
- Assignments and renames reject repeated destinations, including aliases
  and equivalent negative indices. Boolean scalars cannot serve as positions
  or slice bounds. Invalid `cols()` arguments now raise. Sort flags and
  join uniqueness flags require booleans.
- Ambiguous column access now raises `SerifKeyError`, including writes
  and exact names that also identify another column through an alias.
  For duplicate `x` columns at positions 0 and 1, use `.x__0` and `.x__1`.
  The positional alias `col0_` now applies only if the first column has
  no usable name. Use `t.cols(0)` for arbitrary first columns.
  See [Naming](docs/naming.md#duplicates) for migration examples.
- Implicit integer promotion to float or complex storage now raises
  `SerifValueError` if it would round an integer. This includes edits to
  other positions in the same vector. Use `dtype=object` to retain mixed
  Python values or `.cast(float)` to request rounding explicitly.

### Fixed

- Boolean arithmetic, complex absolute values and value-dependent powers
  preserve Python numeric results. Negating the minimum int64 widens safely.
- Decimal128 reads and writes retain all 38 supported digits independently
  of the active Decimal precision. See [the audit](docs/doctrine-audit.md).
- Group keys and positional picks preserve known schemas across empty
  and populated groups. Clarified that `first()` and `last()` keep nulls.
- Multi-column batch writes capture their mask, position vector and source
  vectors before editing. Swapping columns and updating a mask column in
  the same statement now use the original values throughout.
- Joins now retain source columns when a same-named external vector
  supplies the matching key. Full joins no longer lose right-only keys
  or fill a left column with values from an external right vector.
  Shared keys retain declared object schemas even when no rows match.

### Performance and internals

- Optional Rust kernels accelerate filtering, joins, numeric reductions
  and grouped aggregations. Joins can reuse unchanged columns.
- Deferred tables share caching and snapshot logic. Row access decodes
  values on demand, and `aggregate()` and `window()` share a reduction
  planner.

### Documentation and diagnostics

- A [coffee sales tutorial](docs/tutorials/coffee-sales.md) walks through
  reading CSV, identifying missing values and comparing grouped totals.
- Expanded interactive help covers Table, Vector, Schema and typed
  operations. Tests run examples from the README, tutorial, reference
  and docstrings.
- Errors for common mistakes now explain the expected input, what Serif
  received and how to correct it. For example, sort errors distinguish
  an invalid `reverse` argument from a bad flag for one sort key.

## 0.3.2 – 2026-12-15

This release makes `all()` and `any()` skip nulls like every other
reduction, writes all-null columns to Parquet, and hardens the built-in
Parquet reader against malformed files.

### Breaking Changes

- `all()` and `any()` now skip nulls and reduce the known values, like
  `sum()` and every other reduction, instead of folding with Kleene logic.
  `Vector([True, None]).all()` is now `True` (was `None`), and
  `Vector([False, None]).any()` is now `False` (was `None`). Neither
  returns `None` any more. Element-wise `&`, `|` and `~` keep Kleene
  logic. For the old strict reading, where a null counts against the
  verdict, use `v.fillna(False).all()`.
- With no known values, `all()` returns `True` and `any()` returns
  `False`, and both warn `SerifEmptyReductionWarning`. An all-null vector
  now warns exactly as an empty one does. In `aggregate()` and `window()`,
  groups with no known values return the identity (was `None`) and are
  named in the warning, and bound `all`/`any` outputs are non-nullable.
- `on_empty=` is replaced by `warn_on_empty=True/False`, which only turns
  the warning off and no longer chooses the result. It accepts only
  `True` or `False`.
- Column dot names now collapse runs of underscores, like any other run of
  separators: `a__b`, `a _ b` and `a - b` all become `.a_b` (`a__b` used
  to stay `.a__b`). A column named `total__abc` is now `t.total_abc`;
  `t['total__abc']` still works. Because no dot name contains `__` any
  more, the trailing `_` that names shaped like `<name>__<digits>` used to
  get is gone: a column named `x__1` is now `.x_1` (was `.x__1_`), and
  `<name>__<position>` belongs only to duplicate-column accessors.

### Fixed

- `to_parquet()` now writes a column that is None in every row. Such a
  column has no value to type it, so it infers as `object`, and the writer
  used to refuse it as a mixed-type column. It is now written as Parquet's
  Null logical type (OPTIONAL INT32, no value bytes), the same way pyarrow
  and DuckDB write an all-null column. Both Parquet readers, the built-in
  one and the PyArrow path, now read Null columns, whether serif or
  another tool wrote them, as all-None `object` columns, the same as
  `Vector([None] * n)`. An object column with any value in it is still
  refused, and a file whose Null column holds a value raises
  `SerifValueError`.
- `to_parquet()` now writes a `Decimal` column with no known values (zero
  rows, or None in every row) as `decimal(1, 0)` instead of raising
  "empty Decimal column has no values to determine scale and precision
  from". Scale and precision are the largest needed by any known value,
  starting from 0 and 1, so with no values those starting points are the
  answer. No stored value depends on them. After a round trip the column
  shows as `Decimal(1,0)` where it showed as `Decimal`.
- The built-in Parquet reader (used when PyArrow is not installed) now
  checks the sizes and counts a file declares before trusting them, so a
  small malformed file raises `SerifValueError` promptly instead of
  hanging or allocating far more memory than the file holds:
  - A footer list or map claiming more elements than the bytes left
    in the file is rejected. This used to loop for as long as the count
    said.
  - A page with a negative size or value count is rejected. A negative
    size used to send the reader back to the same page forever.
  - A BOOLEAN page whose packed bits are shorter than its value count is
    rejected before the output is allocated.
  - GZIP pages decompress only up to their declared uncompressed size
    and must match it exactly, as Arrow requires. A small compressed page
    can no longer expand to many megabytes.
- Parquet files with an unknown `list<bool>` metadata field are now read
  correctly. Bools inside a Thrift list take one byte each, and the
  reader used to skip them as zero bytes, which corrupted the rest of
  the footer.
- A truncated or corrupt GZIP Parquet page now raises `SerifValueError`
  instead of a raw `zlib.error`.

## 0.3.1 – 2026-10-23

This release stores dates and datetimes as integer ticks, making date work
fast end to end, and speeds up null tests, fills and membership tests.

### Changed

- `date` and `datetime` columns are now stored as integer ticks: days
  since 1970-01-01 (int32) and microseconds since 1970-01-01 (int64), the
  same encodings Arrow and Parquet use. Values still read back as Python
  `date` and `datetime` objects. Comparisons, `is_in()`, sorting,
  grouping, joins, `min()`/`max()`, `unique()`, filtering and whole-day
  date arithmetic (`± int` or `timedelta`, `date - date`, `eomonth()`)
  work on the integers, and Parquet reads and writes copy the tick
  buffers directly.
- A column holding a value that can't be stored exactly as a tick (a
  timezone-aware datetime, a datetime with `fold=1`, or a `date` or
  `datetime` subclass such as pandas `Timestamp`) keeps Python-object
  storage and warns with a `UserWarning`. Values are unchanged.
- A plain `date` in a column inferred as `datetime` is now stored as
  midnight of that day, so it reads back as a `datetime`, matching
  assignment and `fillna()`.
- Comparing a date column with an ISO date string or a `datetime` now
  sets the result's nullability from the column schemas, like every
  other comparison.
- Reading a Parquet file with a date or timestamp outside Python's range
  (years 1–9999) now raises `SerifValueError` naming the column, at load,
  with or without PyArrow installed.
- `is_na()` reads the null bitmap for every masked column, unpacked by
  NumPy when it is installed.
- `fillna()` with a value of the column's own type writes it into the
  null lanes with NumPy for int, float, bool, date and datetime columns.
- `is_in()` runs NumPy for numeric and date columns and PyArrow for
  string columns, with results identical to Python's `==`.
- `Vector.filled()` builds its storage in bulk, and slicing a nullable
  column no longer rebuilds its null mask one bit at a time.
- The optional Rust kernels now sort on date and datetime keys and join
  on date keys.

## 0.3.0 – 2026-10-22

This release adds optional compiled Rust kernels with compiled wheels for
every major platform, one-way freezing of Tables and Vectors, and stricter
null semantics for `None` comparisons and boolean reductions.

### Breaking Changes

- Comparing a Vector against scalar `None` with `==` or `!=` now raises
  `SerifTypeError` instead of warning and returning a missingness mask.
  Use `v.is_na()` or `~v.is_na()` to test for missing values.
- `all()` and `any()` now fold with Kleene logic instead of skipping nulls.
  A known falsy element settles `all()` to `False` and a known truthy
  element settles `any()` to `True`; otherwise any null makes the result
  `None`. A nonempty all-null Vector returns `None` without a warning.
  Empty input still returns the identity and warns
  `SerifEmptyReductionWarning`, and `on_empty` now applies only to empty
  input.
- Errors and docs now call table-owned columns "read-only" instead of
  "frozen", which now means only the permanent state set by `freeze()`.
  Code that matches on the old error text needs updating.
- A column named `freeze` or `frozen` now collides with the new reserved
  names and gets a suffixed dot-access name, like other reserved names.

### Added

- `Table.freeze()` and `Vector.freeze()` permanently forbid in-place
  changes, for handing a value to code that must not change it. Writes,
  column replacement, renames and `batch()` on a frozen object raise
  `SerifTypeError` with the fix: a private `copy()`. There is no
  unfreeze. Copies and derived results are new, unfrozen objects. The
  `frozen` property reports the state.
- Optional compiled Rust kernels (`serif._rust`) accelerate int64
  arithmetic (`+`, `-`, `*`, `//`, `%`, nullable or not), single-key
  int64 joins, and `Table.sort_by()` / `Vector.sort_by()` over int,
  float, bool and categorical keys. Results are identical to pure
  Python's, including row order for ties and null placement. Cases the
  kernels cannot reproduce exactly (int64 overflow, NaN sort keys,
  2**32 - 1 or more rows) fall back to NumPy, PyArrow or pure Python.
- Compiled wheels for CPython 3.10–3.14 on Linux (manylinux and
  musllinux, x86_64 and aarch64), macOS (arm64, and x86_64 from 10.13)
  and Windows (x86_64). A pure-Python wheel and the sdist are still
  published, so other platforms install without a Rust toolchain.

### Changed

- Building from source now requires `setuptools-rust`. The `SERIF_RUST`
  environment variable controls the extension: `optional` (the default)
  builds it when a Rust toolchain is available and otherwise installs
  pure Python, `required` fails the install if it cannot build, and `off`
  never builds it.

### Fixed

- `Table.sort_by()` now respects categorical ordering for categorical columns
  and categorical Vector sort keys, including descending sorts and configurable
  null placement.
- `full_join()` on a key with the same name on both sides now fills the
  de-duplicated key column from the right side on right-only rows, instead
  of reporting those keys as null. Null keys still never match.
- `sum()` on an empty Vector with no dtype now returns `0` instead of
  raising.

### Performance

- Rust runs ahead of NumPy and PyArrow for the operations it covers.
  Integer arithmetic is faster than the NumPy path, sorts no longer run
  through Python's own sort, and joins on sparse int keys are faster;
  dense-key joins match NumPy.
- Forward division (`/`, `//`, `%`) no longer scans every lane for zero
  divisors in Python before the accelerators run. Every backend declines
  a valid zero divisor, so the scan runs only on the pure-Python path,
  and `ZeroDivisionError` is raised exactly as before.

## 0.2.2 – 2026-08-13

This release adds dedicated math and statistics APIs, strengthens schema
preservation, and improves mutation and I/O safety.

### Breaking Changes

- Vectors no longer forward arbitrary missing attributes and methods to their
  Python scalar values. Only APIs supported by the Vector's dtype are exposed;
  unsupported attributes now raise `AttributeError`.

### Added

- Numeric Vectors now expose a `v.math` namespace for pointwise Python `math`
  operations and the `fsum`, `prod`, `gcd`, `lcm`, `hypot`, and `dist`
  reductions.
- Real numeric Vectors now expose a `v.stats` namespace for means, medians,
  quantiles, modes, variance and standard deviation, covariance, correlation,
  and linear regression. Statistical reductions skip nulls, while paired
  operations skip incomplete pairs.
- `Vector.constant()` and `Table.constant()` create constant outputs for
  `aggregate()` and `window()`, with optional explicit dtype and nullability.
- Numeric `mean()` and `std()` now use the statistics implementations;
  population standard deviation is available as `v.stats.pstdev()`.

### Fixed

- Zero-row Table operations now retain their declared columns, names, order,
  dtypes, and nullability through selection, sorting, aggregation, windows,
  joins, append, and rename. Custom aggregation outputs whose result types
  cannot be inferred remain present with unresolved schemas.
- Parquet writes now preflight dtype/storage compatibility, explicitly reject
  categorical columns unless cast to plain strings, and replace destinations
  atomically from a completed sibling temporary file. Validation and I/O
  failures therefore leave existing destinations unchanged.
- Header-only CSV files preserve duplicate columns instead of silently
  deduplicating their names.
- Categorical payload columns no longer degrade to strings during joins;
  category domains and ordering are preserved, and null padding produces
  nullable categoricals on optional join sides.
- Vector concatenation now resolves a common result schema for Vector, scalar,
  and iterable inputs: nullability widens, compatible numeric kinds promote,
  and incompatible ordinary kinds become `object`. Matching categorical
  domains remain categorical, while conflicting domains or categorical/plain
  string columns become `str`.
- Dtype promotion now changes the concrete typed Vector subclass together with
  `Schema.kind`, preventing stale dtype-specific APIs after promotion.
- Categorical comparisons now reject Vector operands with unequal lengths
  instead of truncating results or failing with an indexing error.
- `Vector.filled()` now rejects boolean, non-integer, and negative lengths with
  explicit Serif errors while retaining zero as a valid length.
- Failed Vector assignments and non-batch multi-column Table assignments are
  atomic across validation and dtype promotion. `batch()` retains its
  documented partial-mutation behavior across separate column writes.

### Performance
- PyArrow is imported only when Parquet column data needs decoding; importing
  Serif and inspecting footer-backed names, schemas, and shapes remain lazy.
- Interactive inspection preserves deferred columns: `dir()` and tab
  completion use cached metadata, wide Table reprs load only displayed columns,
  and column previews read only their displayed head and tail values.
- Schema-known reductions build canonical packed result storage directly
  without a second inference pass. Constant reductions also produce group
  results without materializing group slices.
- NumPy accelerates exact fixed-width `v.math` operations: `fabs`,
  `isfinite`, `isinf`, `isnan`, `ceil`, `floor`, `trunc`, `sqrt`,
  `copysign`, and `nextafter`. Unsupported storage and Python-specific
  exception or bigint cases fall back to the pure-Python path.
- NumPy accelerates fixed-width integer `v.math.gcd()`, plus `lcm()` and
  `prod()` when a preflight proves signed-int64 intermediates cannot overflow.
  Null skipping, empty identities, and zero-product cases remain exact;
  unsupported or unproven inputs fall back to Python. `fsum()`, `hypot()`, and
  `dist()` remain pure to preserve Python's numerical behavior.
- NumPy accelerates fixed-width `v.stats` medians and quantiles, `fmean()`,
  floating-point `mean()`, and floating-point population/sample variance and
  standard deviation. Discrete results preserve Python values and scalar
  types; floating results preserve the formula with normal rounding tolerance.
  Exact-result integer and non-finite cases fall back to Python where needed.

- PyArrow is loaded only when Parquet column data is needed, and interactive
  inspection avoids materializing deferred columns unnecessarily.
- Supported fixed-width math and statistics operations now use NumPy
  acceleration. Operations requiring Python-specific or exact semantics
  continue to fall back transparently.

## 0.2.1 – Recursive Semantics & Direct Storage

This release is a project-wide refactor of Serif's semantic and physical
execution layers. Vector and Table now follow one explicit recursive operation
model; pure Python remains the semantic authority, optional backends implement
deterministic physical kernels, and construction, execution, and I/O keep data
in canonical Serif storage instead of repeatedly boxing whole columns into
Python containers.

### Breaking Changes
- Breaking, pre-1.0: `Vector.isna()` is now `Vector.is_na()`.
- Breaking, pre-1.0: `Table.rename({old: new})` is now
  `Table.rename_columns({old: new})`. Behavior is otherwise unchanged.
- Breaking, pre-1.0: `Vector.pluck()` and the fingerprinting API were removed.
- Breaking, pre-1.0: the optional dependency extra `serif[arrow]` is now
  `serif[pyarrow]`.
- Breaking, pre-1.0: `all()`/`any()` over zero valid values no longer raise.
  They return the Python identities — `True` and `False`, respectively — and
  emit `SerifEmptyReductionWarning`. `on_empty=` states the empty-case verdict
  explicitly and silences the warning. `SerifEmptyReductionError` was removed
  from the public exports.
- Comparing a Vector with scalar `None` now follows Python's missingness answer:
  `v == None` returns the same total boolean mask as `v.is_na()`, and
  `v != None` returns its inverse. These spellings warn so accidental scalar
  `None` comparisons remain visible. Vector-to-Vector comparisons still
  propagate null where either side is unknown.

### Added
- Applicable Vector operations now lift consistently over Tables while
  preserving shape and column names. This includes comparisons, unary and
  reverse arithmetic, logical and bitwise operations, casts, `to_object()`,
  `fillna()`, `is_na()`, and `is_type()`.
- `Vector.coalesce()` and same-shaped `Table.coalesce()` select the first
  non-null value positionally.
- `Vector.is_in()` and `Table.is_in()` provide element-wise membership using
  Python equality. Including `None` among the members explicitly includes
  missing positions.
- Tables gain row-aware `dropna()` and stable row-wise `unique()`.
- Table selection accepts a list of column names:
  `t[['col 1', 'col 2']]`.
- Table mutation supports Vector-valued masked assignment and fully validated
  two-dimensional assignment, including `t[mask, 'col'] = v[mask]`.
- Python keywords are treated as reserved dot-access names, so columns such as
  `class` sanitize to reachable accessors such as `.class_`.

### Changed
- Null behavior now follows the rule “Python governs values and answers; SQL
  governs row matching.” Joins never match a key containing null, while
  grouping and aggregation retain `None` as a group.
- Empty-verdict groups in `aggregate()` and `window()` receive the `all()` or
  `any()` identity and emit one warning per output column naming the affected
  group keys.
- Table iteration now yields distinct, stable row values. Retaining one row no
  longer causes it to change as iteration advances.
- Table-owned column metadata is frozen along with its values; rename columns
  through the Table.
- Table assignments are fully validated before mutation, preventing partial
  writes when a later value or column is invalid.
- `Table.to_dict()` raises on duplicate export keys instead of silently losing
  a column.
- The repr footer no longer repeats per-dtype column counts.
- Appending `None` correctly promotes established schemas to nullable, and
  untyped mixed-kind construction infers `object` without a spurious fallback
  warning.
- Public exception behavior is normalized: explicit dtype violations and
  ambiguous `bool(Vector(...))` raise `SerifTypeError`; out-of-range
  `Table.cols()` access raises `SerifIndexError` across eager, deferred, and
  lazy-Parquet tables.

### Performance
- Numeric, boolean, string, decimal, and validity data now build directly into
  canonical storage, including pre-allocation for dense known-size results.
- NumPy join/group indexers stay as arrays through selection, and Arrow grouped
  keys and sums stay in Serif storage instead of round-tripping through Python
  lists.
- Python grouping, joins, sorting, categorical transforms, and known-dtype
  operations no longer box complete columns into tuples or lists.
- CSV reading accumulates cells column-first, performs one inference pass per
  column, and constructs the result without an intermediate row matrix or
  constructor recopy.
- The pure Parquet reader decodes nullable numeric and other supported physical
  values directly into canonical storage, concatenating pages and row groups
  once.
- Parquet writing encodes directly from Serif storage and streams validated
  pages instead of materializing non-null Python lists or buffering the entire
  file.

### Internal
- The former Vector and Table monoliths were decomposed into thin public
  classes, semantic modules, row/column mechanics, and isolated Table algebra
  for transpose, joins, grouping, aggregation, and windows.
- Execution now uses an explicit `DECLINED` contract. Optional NumPy and Arrow
  backends may decline unsupported physical cases, but invalid operations and
  backend defects raise normally; pure Python is the mandatory final path.
- Physical implementations are separated into Python, NumPy, and Arrow backend
  packages, the legacy `_accel` package was retired, and structural tests lock
  the dependency direction.

## 0.2.0 – Optional Acceleration & Value Semantics

### Changed
Breaking, pre-1.0: **read through the column, write through the table**
(docs/mutation.md).
- Table-owned columns are frozen: `t.v[0] = 5`, `t['v'][0] = 5`, and
  mutating a column read out earlier all raise `SerifTypeError` (the
  message contains the fix). This closes the alias-mutation path for
  good — a vector read out of a table can never change the table, and
  vice versa.
- Write through the table instead: `t[t.v == 'old', 'v'] = 'new'`,
  `t[3, 'v'] = 5`, `t[0:100, 'v'] = 0`. Owner writes swap in a freshly
  rebuilt column (swap-on-write), so copies, slices, filtered results,
  and previously read-out columns are all stable snapshots by
  construction.
- Standalone (wild) vectors and `.copy()` results remain mutable.

### Added
- Optional NumPy acceleration for fixed-width elementwise operations, logical
  operations, reductions, boolean filtering, positional gathering, grouping,
  and joins. NumPy views Serif's existing buffers and declines to the pure
  implementation whenever it cannot preserve exact Python semantics.
- Optional PyArrow acceleration for variable-width string operations,
  string grouping and join probes, checked numeric operations, and Parquet
  decoding. PyArrow works with or without NumPy installed.
- Four supported dependency modes: pure Python, NumPy only, PyArrow only, and
  NumPy + PyArrow. Exact operations agree across modes; null behavior, errors,
  schemas, and concrete Python scalar types remain the same. Floating-point
  reductions retain their documented bounded-rounding allowance.
- Complete decimal128 Parquet round-tripping, including nullable columns and
  preservation of scale and precision, in both the pure and Arrow readers.
- Footer-backed Parquet reads: `read_parquet()` now returns a Table-compatible
  deferred source whose columns materialize independently. Ordinary boolean
  masks flow into unread columns, skip all-false row groups, and preserve the
  existing `MaskedTable` latch/mutation semantics. The pure reader uses bounded
  chunk reads; optional Arrow acceleration reads projected columns and uses
  bounded record batches for masked payloads.
- `Table.batch()` — bulk-edit scope for read-modify-write loops:
  `with t.batch() as m:` copies each column's buffers once on entry
  (un-sharing), then point writes land raw and O(1) (~4,200× faster
  than per-statement rebuilds on a 10k-write loop); exit refreezes
  everything, including column refs that escaped the scope. Observable
  semantics identical to table-addressed writes.
- `ArrayStorage`/`BoolStorage` gain `private_copy()` and
  `write_inplace()`; other backends decline and keep rebuilding.
  `BitMask` gains in-place `set_null`/`set_valid` for privately-owned
  masks.

## 0.1.8 – Readable Footer dtype Summary

### Changed
- Table repr footer now summarizes dtypes as `type:count` pairs, most common
  first, so it reads as an at-a-glance dominance summary. The old `N×dtype`
  form (`<18×str, 12×int, 6×float, +4>`) crowded counts against type names and
  reused `×` for both dimensions and multiplication; the new form
  (`<str:18, int:12, float:6, date:4>`) separates them and frees `×` to mean
  dimensions only.
  - A count of one is dropped (`date`, not `date:1`); a homogeneous table drops
    the count entirely (`<int>`) since the total is already in the `R×C` prefix.
  - Ties keep column (first-appearance) order.
  - With six or more distinct dtypes, the first four are shown and the rest fold
    into ` ...+N` — e.g. `<str:50, int:20, float:10, date:5 ...+2>` — where `...`
    signals more is hidden and N (always ≥ 2) counts the folded dtype groups.

## 0.1.7 – API Cleanup & Bit-Packed Masks

### Changed
Breaking, pre-1.0 API cleanup (#39, #40):
- Name property split: `Vector.name` → `Vector.vector_name`, `Table.table_name`.
  This frees `name` as a column — `t.name` now returns a column called `name`
  instead of the property shadowing it.
- `Table.join` → `Table.left_join`; the joins are now `inner_join` /
  `left_join` / `full_join`.
- `rename_column` / `rename_columns` → `Table.rename({old: new})`: returns a new
  table; string keys rename by name (an ambiguous duplicate name raises),
  integer keys rename by position.
- `Vector.new` → `Vector.filled(value, length)`.
- `Vector.isinstance` → `Vector.is_type` (element-wise; isinstance/subclass semantics).
- `Vector.alias` now (re)names any vector, not just unnamed ones — the chainable
  counterpart to the `.vector_name` setter.

Other:
- `peek()` replaced by the `t._` accessor: a schema listing, one row per column
  with its dot-accessor. (#36)
- repr lists column dtypes in the footer. (#35)

### Added
- `Table.drop(*names)` — drop column(s) by name (varargs or a list); returns a
  new table. (#40)
- Reserved-name collision warning: naming a column after a method/attribute
  (`sum`, `count`, …) warns at construction, since dot-access resolves to the
  method — reach the column with `t['sum']` or the `.sum_` accessor. (#40)
- Bit-packed null masks (`BitMask`): one bit per element in Apache Arrow
  validity layout (1=valid, LSB-first), replacing the byte-per-element mask —
  ~8× smaller and the groundwork for zero-copy Arrow interop. (#38)
- `DecimalStorage`: Arrow-format 16-byte decimal128 storage backend — the
  foundation for decimal columns, with full support arriving alongside pyarrow
  in 0.2.0. (#41)

### Removed
- `Vector.product()`. (#40)
- Deprecated `Vector.rename()` — set `.vector_name`, or use `.alias()`. (#40)

### Docs
- README refresh. (#37)


## 0.1.6 – Parquet, Null Doctrine & the Hardening Pass

### Added
- Zero-dependency Parquet I/O: `read_parquet` / `write_parquet` — writes a
  PLAIN/UNCOMPRESSED subset any Parquet reader consumes; reads UNCOMPRESSED
  and GZIP files from other tools (#27, #33)
- Arrow-style string storage (`StringStorage`): contiguous UTF-8 buffer +
  offset array, lazy per-value decode (#28)
- Join cardinality contracts: generic `on=` for shared key names,
  `expect_right_unique` / `expect_left_unique` (#24)

### Changed
- **Three-valued null semantics** (see `docs/null-semantics.md`): element-wise
  ops propagate null (unknown in, unknown out); `&`/`|` are Kleene on bool
  vectors, bitwise on int; null mask entries exclude rows (SQL WHERE);
  aggregates skip nulls (#26, #30)
- **Verdicts need evidence**: `all()` / `any()` over zero valid values raise
  `SerifEmptyReductionError` unless `on_empty=` supplies the empty-case
  verdict; aggregations re-raise with the group's coordinates (#32)
- Null masks standardized on 1=valid / 0=null (#26)
- Adding a wrong-length column to a Table raises instead of warning (#25)
- Strict CSV numeric inference (leading-zero identifiers stay strings;
  over-long rows raise); default encoding `utf-8-sig` (#29)
- Reverse-op dtype promotion (`1.5 + int_vector` → float); incompatible-type
  arithmetic raises `SerifTypeError` instead of degrading silently (#29)
- `date - date` yields int days; type inference is order-independent
  (`[None, 1, 2]` infers like `[1, 2, None]`) (#29)

### Fixed
- Parquet reader never misreads: unknown converted/logical types (DECIMAL,
  TIME, unsigned 32/64-bit, nanosecond timestamps), DataPage V2, and
  dictionary/RLE value encodings raise instead of decoding to plausible
  wrong values; DECIMAL is rejected on write and read pending real support;
  truncated files raise `SerifValueError` (#33)
- Thrift footer parse desync on long-form field ids; timestamp encoding uses
  integer math (microsecond-exact far from the epoch) (#29)
- String-vector `sort_by`/`dropna`/unary crashes, `StringStorage` negative
  indexing, reverse-sort null placement, `_Category` clone coherence (#29)
- `count()` arity on strings, `date + timedelta`, NaN/inf-safe repr (#29)

### Internal
- Storage protocol conformance suite; `take(indices)` on every backend (#29)
- Structural refactor of `table.py` and `_vector/base.py`; test-suite
  consolidation (#31)
- Row-as-vector: rows expose on-demand storage so base Vector methods work on
  them read-only (#29); dead-code purge (#29, #31)

## 0.1.5 – First/Last Aggregations & Nullable Fixes

### Added
- `first()` and `last()` aggregation functions
- Fanning — broadcast aggregation results back over the source table
- `ordered_pick()` for selecting values by ordering criteria

### Fixed
- `max()` and `min()` raising errors on `None` values in nullable vectors

### Internal
- Derived tables now track their source type
- Removed unreachable/dead code paths

## 0.0.1 – Namespace Reservation
- Placeholder release to reserve package name while finalizing implementation.

## 0.1.0 – Initial Release
- First functional release of serif
- Core `Vector` and `Table` classes
- Boolean indexing, slicing, and masking
- CSV I/O with automatic column sanitization
- Joins and aggregations
- Interactive display with rich `__repr__`

## 0.1.1 – Core Usability Improvements
> **Note:** This version was tagged but not immediately published to PyPI.

### Added
- Table sorting
- Column access by string name
- `Vector.peek()` for quick inspection

### Changed
- Vectors preserve element type when homogeneous, even if not explicitly supported
- Increased default `__repr__` row limit
- Improved type inference fallback behavior

## 0.1.2 – Column Access & Naming Semantics

### Changed
- Column dot-access now explicitly includes column index to remove ambiguity
- `(a + b).rename(...)` renamed to `(a + b).alias(...)` for semantic clarity
- Column naming behavior standardized across table operations
- Sanitized column names no longer rely on implicit iteration checks

### Fixed
- `None` handling in float `__repr__`
- Removed triple-underscore edge cases in display
- Warnings added for duplicate column keys (with test coverage)

### Internal
- Replaced `hasattr(__iter__)` checks with explicit `isinstance(...)`
- Refactored helper layout and imports for readability
- Added contributing guidelines, PR templates, and code of conduct

## 0.1.3 – Table Dictionary Export

### Added
- `Table.to_dict()` method for converting tables to dictionaries

## 0.1.4 – Aggregation Redesign & Categorical Vectors

### Added
- `category` vector type with null behavior, string-vs-category comparisons, and `set_category()`
- Table construction from 2D lists of lists
- No-groupby aggregations — omit `groupby` to aggregate the entire table as one group

### Changed
- Aggregation API redesigned: `aggregate()` and `window()` now use `groupby=` and `aggregations=` dict instead of the old keyword-per-aggregation style
- More expressive errors for incorrect aggregation syntax
- Row iterator optimized to avoid materializing intermediate objects

### Fixed
- Tables can now be constructed from dissimilar (mixed-type) vectors
- Documentation: corrected `aggregate()` and `window()` examples in README and docs that showed a non-existent API (`over=`, `sum_over=`, etc.)

### Internal
- Storage backend refactored and renamed (`_underlying` removed in favor of `storage`)
- Performance: fast-path vectors when type is known, reduced allocations, walk iterables once, removed deepcopy
- Data-type refactor; precomputed output types
- Removed alias tracker; cleaned up unreferenced files; tabs/spaces normalized
