# Serif Design Invariants

These rules define the contract of the library.  
Breaking any of them requires updating this file and providing strong rationale.

## 1. A Vector has exactly one dtype
All elements share a single Python-native kind. The common kinds are
`int`, `float`, `bool`, `str`, and `date`; `datetime`, `complex`, and
`bytes` are also supported.

Untyped construction infers one dtype from the complete input. Compatible
Python numeric kinds promote when exact. Incompatible mixed kinds infer
`object`. Users may also opt out of typed operations explicitly with
`v.to_object()`.

An explicit or established non-object dtype is a constraint. Incompatible
values raise instead of silently degrading the Vector to `object`. There is
implicit numeric promotion only when the stored values survive exactly.

### Integer precision during storage

An integer must be exactly representable when stored as a float or the real
part of a complex number. Otherwise Serif raises `SerifValueError`. This
applies to inferred and declared schemas, including mixed numeric CSV
columns. The final schema determines what needs checking. An object column
can keep the original Python integer alongside a float.

```python
from serif import Vector

n = 2**53 + 1
v = Vector([n, 1])
v[1] = 1.5                     # raises, v still contains [n, 1]
Vector([2**60, 1.5])           # succeeds, this power of two fits exactly
Vector([n, 1.5], dtype=object) # preserves both original values
Vector([n]).cast(float)        # explicitly permits rounding to 2**53
```

On assignment, both incoming and retained values must fit. Replacing the
large integer itself with a float is fine when all remaining integers fit.
An explicit schema such as `dtype=float` still enforces exact storage.
Use `.cast(float)` or `.cast(complex)` to request conversion with rounding.
Python arithmetic and floating-point reductions retain their own rounding
rules. Batch edits retain their documented partial progress.

## 2. A Table is a list of column vectors
A Table is a Vector of equal-length column Vectors. Each column has its
own schema and storage. Nested Tables are unsupported.

### Recursive algebra

For a Table `t` of shape `(r, c)`, `t.cols()` yields `c` Vectors of length
`r`. The Python sequence interface traverses the other axis. `len(t)` is
`r`, iteration yields rows, and integer subscription selects a row.
For a valid row position `i`, reading `t[i]` gives the same values in the
same order as reading position `i` from each column.

For operations defined on all the participating columns, the following
relationships hold.

- **Pointwise operations preserve shape.** Applying a scalar operation
  such as `t + 2` gives the values and schemas of applying it to each
  column independently. For two equally shaped Tables, pointwise binary
  operations pair corresponding columns by position.
- **Column reductions consume the innermost dimension.** A Vector sum
  produces a scalar. A Table sum produces a Vector of shape `(c,)` with
  the column totals in order, subject to ordinary Vector type inference
  and the [floating-point policy](#15-floating-point-reductions).
- **Row selection commutes with pointwise computation** when both orders
  are defined. For a fixed compatible Boolean mask `m`, `(t + 2)[m]` and
  `t[m] + 2` have the same shape and values. A reduction can depend on
  every selected row, so this rule does not extend to reductions.
- **Empty dimensions retain their meaning.** Copying a Table of shape
  `(0, c)` preserves its shape, including when `c` is zero. Counting
  known values produces one zero per column. With zero columns, the
  result is a one-dimensional empty Vector.

The [conformance tests](../tests/test_recursive_algebra.py) exercise these
relationships with the same expectations across execution backends.

## 3. Filtering is done via boolean masks
No string queries.  
No lambdas.  
No SQL-like syntax.  
Explicit mask vectors are the sanctioned path.

(Row selection by integer-index lists exists but is discouraged and
warns — see docs/gotchas.md.)

Boolean scalars cannot stand in for integer positions. Sort flags
(`reverse`, including each per-key flag, and `na_last`) and join uniqueness
flags require actual booleans. A single assignment or rename must address
each [destination](indexing.md#positions-masks-and-repeated-destinations)
at most once.

## 4. Math preserves shape
Elementwise operations require matching lengths.  
The output length equals the input length.  
Scalars broadcast deliberately; vectors never broadcast by length, align by
label, or recycle values.

## 5. Names do not propagate through math
Value-producing operations such as math, comparisons, `is_na()`, `is_type()`,
string methods, and `unique()` return unnamed vectors. Structural selections
and same-column operations — copy, slice, mask, sort, cast, `fillna()`, and
`dropna()` — retain the source name. Use `.alias()` to name a derived value
explicitly.

## 6. Column names do not need to be unique
Tables may contain repeated names.  
A name or alias must identify exactly one column before a read or write.
A literal label cannot override a competing alias. Choosing by column
order could silently redirect a calculation or an edit after a reorder.
Ambiguous access raises `SerifKeyError` with candidate labels and positions.
Use `t.cols(i)`, `t[row, i]`, or the indexed dot accessors shown in `t._`.
See [Naming](naming.md#duplicates).

## 7. Sanitized attribute names are purely syntactic sugar
Dot-access names are derived from column names by a deterministic
sanitization pipeline — the exact rules live in docs/naming.md, and
only there.

Sanitized names never affect actual column names.

## 8. The repr must never be ambiguous
`repr()` shows:
- head/tail  
- full shape  
- vector/table dtype(s)  
- clean alignment  
- not enough data to reconstruct via eval()  

String values are quoted and escaped. Missing values and omission markers
remain unquoted. Finite floats retain enough digits to recover their value.
The preview is for human inspection. It does not serialize the container.

## 9. Tables never infer dtypes from rows
Rows are derived from columns.  
Column dtypes define the table, not the reverse.

## 10. No automatic alignment or index-merging
Tables do not align on labels.  
No auto-joins.  
No auto-broadcasting across columns.

All joins/merges must be explicit.

## 11. Vector iteration yields scalars
`for x in v:` yields plain Python scalars in index order.  
Null positions yield `None`.

## 12. Table-owned columns are complete values
Data and metadata read out of a table are read-only. Element assignment,
`.vector_name = ...`, and `.alias(...)` all raise on table-owned columns.
Write data through table indexing and rename through `Table.rename_columns()`.
A `.copy()` is an independent mutable and renameable Vector.

## 13. Frozen objects never change in place
After `freeze()`, a Vector or Table — and every column of a frozen
Table — rejects element assignment, column replacement, renames, and
`batch()`. There is no unfreeze. Copies and every derived result are
new, unfrozen objects.

## 14. Row cardinality does not define table schemas

A positive row count with zero columns raises `SerifValueError`. Returning
an empty table in that case would lose rows. Group keys and bound
`first()` and `last()` picks preserve known source schemas, including
object columns. A pick from empty input can introduce a null.
Rows determine how many values a Table contains, not which columns exist.
When an operation produces zero rows, every output column implied by that
operation remains present with its name, order, and known dtype.

This applies to row selection, column projection, aggregation, windows,
joins, append, and rename. Join key de-duplication and outer-join nullability
are computed from the join operation even when it emits no row pairs.
An empty custom aggregation whose result dtype cannot be derived statically
retains its declared column with an unresolved schema instead of dropping it.

## 15. Floating-point reductions

With one native int64 key (including nullable keys) or a composite key of
int64 and/or UTF-8 columns that fits the checked encoding,
`Table.aggregate()` and `Table.window()` can share one Rust grouping across bound numeric
`sum`, `mean`, and `count` operations. Each int64 or float64 source is
scanned once. Groups follow first appearance, including a null key.
Integer sums are exact and float sums use one compensated accumulator
per group. Built-in `len` counts every row and can run alone or alongside
these reductions. Column `count` skips nulls. Groups without known values have zero
sum and count and a missing mean. Unsupported requests and nonfinite
float totals return to the existing aggregation paths.

For native int64 vectors, Rust sums known values in one pass and returns
an exact Python integer. AVX-512F and AVX2 kernels accumulate high and low
32-bit words separately in bounded blocks and combine them in 128 bits.
Portable Rust accumulates directly in 128 bits. Larger Python integers
retain the existing arbitrary-precision fallback.

Ordinary floating-point reductions such as `sum()` and `mean()` may use
different numerical algorithms and evaluation orders across backends.
Floating-point addition rounds intermediate results. When large terms
cancel, rounding can erase most of the answer.

```python
from serif import Vector

v = Vector([1e16, 1.0, -1e16] * 10_000)
v.sum()        # Backend-dependent. One NumPy run returned 476.0.
v.math.fsum()  # 10000.0
```

The exact sum of each triple is 1. Adding 1 to 1e16 in binary64 rounds
back to 1e16. Subtracting 1e16 then leaves zero. Grouping the additions
differently can recover some or all of those ones. No fixed number of
matching digits is guaranteed for ordinary reductions.

For native float64 buffers, ordinary Vector sum and mean try Rust's
Neumaier compensated sum first. It skips nulls in place and counts known
values for the mean. On x86-64, buffers with at least eight values use AVX-512F
when available, then AVX2, with portable Rust as the fallback. Both SIMD
paths use eight independent accumulators and read validity bits directly.
Portable Rust uses eight accumulators for dense data and one for nullable
data, so rounding may vary across CPUs. If the kernel encounters nonfinite arithmetic or is unavailable,
the existing NumPy and Python paths remain available.

Even when every row belongs to one group, a grouped sum can differ from
a Vector sum on the same machine. Combining eight partial sums rounds at
different points than updating a single accumulator. Compensation reduces
this error but can itself lose small terms.

For high-accuracy summation, `v.math.fsum()` follows Python's
`math.fsum` over the non-null values in input order, including its
errors, regardless of installed accelerators. For example, opposite
infinities raise `ValueError` there.

This exception covers rounding from floating-point reduction algorithms
only. Backends must still preserve the selected values, null rules, result
types, empty identities, exact integer sums and errors unrelated to
rounding. It grants no permission to change stored values or silently
narrow inputs.
