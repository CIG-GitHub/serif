# Null Semantics

serif is "Python semantics first": known values use Python operations and
truthiness. A null is a *position with no value* — "we don't know what this
is." Element-wise operations propagate that uncertainty, and logical
operators use Kleene three-valued logic. Summary reductions skip unknowns.
Positional picks keep them. Joins and filter masks require a
positively true match, following SQL row-matching semantics.

## The doctrine (three rules)

> **Element-wise, unknowns remain unknown unless known values settle the answer.**
> Element-wise comparisons, arithmetic, and boolean inversion propagate
> null. Boolean `&` and `|` use Kleene logic: a known false settles AND;
> a known true settles OR.
>
> **Summary reductions discard unknowns. Positional picks keep them.**
> Each summary reduction (`sum`, `count`, `min`, `max`, statistics, `all`, and
> `any`) skips nulls and reduces the known values. With no known values,
> it returns its identity where one exists (`sum` → `0`, `count` → `0`,
> `all` → `True`, `any` → `False`) or `None` otherwise. `all()` / `any()`
> warn when their verdict came from no known values; pass
> `warn_on_empty=False` to silence it.
>
> **Handle absence explicitly.**
> Use `is_na()` to test missingness, `fillna(x)` to replace nulls, and
> `dropna()` to remove them. `None` among `is_in()` members includes
> absence as a category. Scalar `== None` and `!= None` raise.

## Element-wise operations

For a nullable column `v = Vector([1, None, 3])`:

```
v > 2        →  [False, None, True]      # bool? vector
v + 1        →  [2, None, 4]             # arithmetic already propagated
v == v2      →  None wherever either side is null
~(v > 2)     →  [True, None, False]      # NOT unknown is unknown
v == None    →  SerifTypeError          # use v.is_na()
v != None    →  SerifTypeError          # use ~v.is_na()
v.is_na()    →  [False, True, False]     # total bool mask
```

Equality and inequality against scalar `None` raise `SerifTypeError`
with guidance to use `is_na()` or `~is_na()`. The rule includes reversed
operands (`None == v`, `None != v`), categoricals, tables, and empty
inputs. A scalar comparison must not accidentally become a missingness
test when a variable contains `None`.

Between two columns, `v == w` and `v != w` remain null wherever either
side is null: two unknown values might or might not be equal. Consequently,
`v[v == w]` and `v[~(v == w)]` do not reunite to the whole vector.

Extracting a null from a column produces Python `None`. If `w[2] is None`,
`v == w[2]` raises, while comparing the full columns still propagates null
at position 2. Use `v.is_na()` when missingness is the intended question.

### `is_in()`: membership, and absence as a category

`is_in()` preserves unknown membership unless absence is explicitly included.
Membership is Python `==`
(`Vector([1, 2]).is_in([2.0])` matches — the numeric tower is Python's),
and null positions yield null: whether an unknown value is in the group
is unknown. But `None` *among the members* names absence itself:
`v.is_in([1, None])` is `v.is_in([1]) | v.is_na()`, and the mask is
total. This is the classification reading, the same one grouping uses —
the group enumerates categories, and "missing" is a category you may
list. No warning: an enumerated group is deliberate. (A group sourced
from data can carry incidental nulls — `v.is_in(other.key)` — and they
claim your null rows under the same uniform rule; `dropna()` the group
if that is not what you meant.) Members whose *type* can never equal
the vector's dtype do warn: the answer — they match nothing — is
Python's, but a dead member is usually a typo'd group.

### Kleene tables for `&` and `|` (bool vectors)

The known operand can settle the result; otherwise unknown propagates.

```
AND   | True   False  Null          OR    | True   False  Null
------+--------------------         ------+--------------------
True  | True   False  Null          True  | True   True   True
False | False  False  False         False | True   False  Null
Null  | Null   False  Null          Null  | True   Null   Null
```

`^` (xor) has no settling operand: null with anything is null.

### `&`, `|`, `^` on int vectors are bitwise

Dispatch is by dtype. On **bool** vectors these operators are Kleene
logical. On **int** vectors they are Python's bitwise operators —
`Vector([3]) & 1` is `[1]`, exactly as `3 & 1` is `1`. (Values obey Python;
only absence obeys the doctrine.) Every other dtype raises `SerifTypeError`:
`1.5 & 2.5` is a TypeError in Python, so it is one here too.

## Aggregations

`first()` and `last()` take the value at the selected position, including
a null. Both return `None` on empty input. For example,
`Vector([None, 2]).first()` returns `None`. Use `v.dropna().first()` for
the first known value. Grouped and window picks follow the same rule,
so a block pick takes all its values from the same row.

A summary reduction skips nulls, then reduces what remains. If nothing
remains, the result is the reduction's identity where one exists, or
`None` otherwise. An empty vector and an all-null vector therefore give
the same result:

| aggregate | empty or all-null result |
|-----------|--------------------------|
| `sum`   | `0`                    |
| `count` | `0`                    |
| `max`   | `None`                 |
| `min`   | `None`                 |
| `mean`  | `None`                 |
| `std`   | `None`                 |
| `stdev` | `None`                 |
| `all`   | `True`, warns unless `warn_on_empty=False` |
| `any`   | `False`, warns unless `warn_on_empty=False` |

If `[3, None].sum()` is `3` and `[].sum()` is `0`, then
`[None, None].sum()` is `0`. The logical reductions follow the same rule.

### `v.stats`: strip unknown observations before calculating

Real numeric vectors expose Python-style statistics through `v.stats`.
Univariate statistics remove null observations before calculating. If too few
known observations remain for the requested statistic, the result is `None`:
one known value is enough for population variance but not sample variance, and
two are required for quantiles. `multimode()` is the deliberate exception; it
returns `[]` over zero known observations, matching Python's meaningful empty
answer. Invalid known values still raise the underlying Python domain or type
error.

`covariance()`, `correlation()`, and `linear_regression()` first require equal
original lengths, then remove every position where either side is null. They
return `None` when fewer than two complete pairs remain. Weighted
`harmonic_mean()` follows the same pairwise rule for values and weights. This
is the same coordinate policy as `v.math.dist()`: dimensions describe the
original data, while the calculation summarizes only complete observations.

`v.mean()` aliases `v.stats.mean()` and `v.std()` aliases the sample
`v.stats.stdev()`. Use `v.stats.pstdev()` when the observations are the entire
population. NumPy may accelerate fixed-width statistics. All paths reduce
the same known values. [Floating-point reductions](invariants.md#15-floating-point-reductions)
may differ substantially under cancellation. For a high-accuracy sum of
the known values, use `v.math.fsum()`.

### `all()` / `any()`: reduce the known values

`all()` is `True` when every known value is truthy; `any()` is `True` when
some known value is truthy. Nulls are skipped, exactly as `sum()` skips
them. Known nonboolean values retain Python truthiness.

| vector contents | `all()` | `any()` |
|-----------------|---------|---------|
| `[True, None]`  | `True`  | `True`  |
| `[False, None]` | `False` | `False` |
| `[True, False, None]` | `False` | `True` |
| `[None, None]`  | `True`, warns | `False`, warns |
| `[]`            | `True`, warns | `False`, warns |

Element-wise operations carry uncertainty per position; reductions
summarize the observations you have. The two policies do not conflict:

```python
v = Vector([True, None])
v & Vector([None, False])   # [None, False]: Kleene, per position
v.all()                     # True: every known value is true
```

Read the verdicts as statements about known values.
`Vector([False, None]).any()` is `False`: no *known* value is true. It
does not establish that every original value is false.

The rule keeps the duality `v.all() == (not (~v).any())`: `~None` is
`None`, so both sides skip the same positions.

#### When a null should count against the verdict

Fill the nulls with the answer you want them to give:

```python
v = Vector([6, None])
(v > 5).all()                    # True: the known value exceeds 5
(v > 5).fillna(False).all()      # False: the unknown value counts against

w = Vector([4, None])
(w > 5).any()                    # False: no known value exceeds 5
(w > 5).fillna(True).any()       # True: the unknown value counts toward
```

Use `v.is_na().any()` to ask whether any value is unknown.

#### No known values

With no known values, from an empty vector or one whose values are all
null, `all()` returns `True` and `any()` returns `False`, as Python's
`all([])` and `any([])` do. Both warn `SerifEmptyReductionWarning`. A
verdict from no evidence may not be what you meant: a filter that
accidentally selects no rows, or a column that is entirely null, would
otherwise pass a validation or suppress an alarm. Pass
`warn_on_empty=False` to state that you expect this and silence the
warning. The result is the same either way:

```python
flags = Vector([])
flags.all()                        # True, with a warning
flags.all(warn_on_empty=False)     # True, silent

Vector([None, None]).any()                     # False, with a warning
Vector([None, None]).any(warn_on_empty=False)  # False, silent
```

`warn_on_empty` accepts only `True` or `False`; other values raise
`SerifTypeError`. To make these reductions raise instead, use
`warnings.simplefilter('error', SerifEmptyReductionWarning)`.

#### Tables, aggregates, and windows

Table reductions apply the same rule to each column and return a
non-nullable boolean vector. Each column with no known values warns once.

Bound reductions in `aggregate()` and `window()` use the same semantics.
This also applies to per-column blocks in `aggregate()`. Groups with no
known values return the identity, and one warning per output column
names those groups. Bound logical outputs are non-nullable booleans.
Arbitrary lambdas use ordinary result type inference.

An ungrouped aggregation over a table with zero rows still evaluates one
empty group: bound logical reductions return their identities and warn
once per output column, identifying the whole table. A callable's
reduction emits the vector-level warning. Silence it explicitly when
needed: `lambda g: g.flag.all(warn_on_empty=False)`.
Grouped aggregations and windows with no groups produce empty result
columns; no reduction is evaluated and no warning is emitted. Their bound
logical output schemas are non-nullable booleans.

## Filtering and assignment

Boolean masks may be nullable (comparisons on nullable columns produce
them). A null mask entry **excludes** the row — SQL WHERE semantics:
a row must positively qualify to pass a filter.

```
v[v > 6]      # rows known to be  > 6
v[~(v > 6)]   # rows known to be <= 6
```

Neither filter includes the null rows, so the two halves do **not** reunite
to the whole table — honestly: the missing rows are the ones you know
nothing about. (Under the previous False-at-null semantics, the complement
filter silently asserted "null <= 6" — a claim about data that doesn't
exist.) To claim the unknowns, `v[v.is_na()]`.

Masked assignment follows the same rule: a null mask entry assigns nothing.

## Named deviations

**From Python:** scalar equality and inequality against `None` raise in
serif; use an explicit missingness test. Element-wise comparisons involving
null positions propagate null. Python's `all([None])` and `any([None])`
are both `False`, treating `None` as a falsy object. Serif skips the null
as an unknown value, so `all([None])` is `True` and `any([None])` is
`False`, the identities of an empty reduction, with a warning unless
`warn_on_empty=False`.

**From SQL:** `x = NULL` does not match rows; serif rejects `v == None`
and provides `is_na()` for missingness. Serif's `sum` over all-null input
returns `0`, its additive identity, where SQL returns `NULL`. Logical
reductions follow the same rule: `all()` / `any()` over all-null input
return `True` / `False`, where SQL's `bool_and` / `bool_or` return
`NULL`.

## Explicit null tools

`is_na()` tests which positions are null; `~is_na()` tests which are
present. `fillna(x)` replaces nulls with a chosen value. `dropna()` removes
null positions. `is_in([..., None])` includes absence as a membership
category. Scalar `v == None` and `v != None` raise and direct callers to
`is_na()` or its complement.

`warn_on_empty=False` silences the warning from a logical reduction with
no known values. It does not change the result.

## Null keys in joins and grouping

Joins and grouping ask different questions, so null keys follow different
rules.

**Joins:** a key containing a null never
matches another key — a join predicate must be positively true, and equality
involving an unknown *data* value is unknown, not true; matching rows on
unknowns manufactures results out of ignorance (see: pandas). In an inner
join, null-key rows therefore do not appear. In a left
or full join, they survive only as unmatched rows. For a multi-column key, a
null in any component makes the complete key non-matching. Repeated null keys
do not violate `expect_left_unique` or `expect_right_unique`, because they
cannot produce multiple matches.

**Grouping and windows:** null keys form groups. Grouping classifies rows
rather than asserting equality, and silently dropping null-key rows would
discard data. Rows with the same key, including the same null components, are
placed in one bucket; `(None, 'A')` and `(None, 'B')` remain distinct groups.
