# Public API and discoverability audit

Snapshot of [main at 1a9cfa3](https://github.com/CIG-GitHub/serif/tree/1a9cfa3) for the first usability review. This records current behavior. It makes no commitments about new methods, operator changes or deprecations.

## What a user can find

- **Completion can overpromise.** Both `vector_name` and `filled` appear in `dir(t)`. Reading the former raises `AttributeError`. Calling the latter raises `SerifTypeError` with a useful construction example. Use `t.table_name` and `Table({"x": Vector.filled(0, 3)})`. Review whether these entries belong in completion.
- **The receiver matters.** A numeric column advertises `math` and `stats`. The base class does not. A class-only reference would miss much of the interactive API. Conversely, a name in completion does not guarantee that every dtype supports the operation.
- **Some names deserve comparison.** Numeric vectors expose both `std` and `stdev`. Categoricals expose both `isin` and `is_in`. Compare signatures, null handling and results before deciding whether any are redundant.
- **The cost of a method includes column access.** Try a column called `sum` alongside `price ($)`. A new class member can change which column names are usable by attribute. Include collisions in any future API proposal. See [naming](../naming.md).
- **Syntax needs a way in.** The first README example depends on a shift operator. Document the corresponding expression and ownership behavior together. Measure whether readers can find it before proposing aliases.

Here `dir()` means Python's runtime list of names. Editors can hide underscores, use static analysis or add suggestions. The tables report changes to existing Serif values. Reading deferred data can still populate a cache.

## Construction and package exports

[Package exports](../../src/serif/__init__.py) define the starting vocabulary. These names are available on the module.

| Entry point | Behavior | Reading |
|---|---|---|
| `Vector(initial=(), dtype=None, name=None, **kwargs)` | Infers from values or accepts an explicit type or schema. Equal-length vector columns can produce a Table. | [Construction](../../src/serif/_vector/construction.py) |
| `Table(initial=(), dtype=None, name=None)` | A dict supplies named columns. A sequence of Vectors supplies columns. Rectangular lists of lists supply rows. Columns must have equal lengths. | [Table model](../table-model.md) |
| `Schema(kind, nullable)` | Describes value type and nullability. Also exposes tuple operations such as count and index. | [Types](../../src/serif/_vector/dtype.py) |
| `read_csv`, `read_parquet`, `write_parquet` | CSV inference can be disabled. Parquet reading can defer columns. Writing affects the destination file. | [I/O examples](../../README.md#csv-and-parquet) |
| `set_repr_rows` | Changes display configuration. | [Display](../repr.md) |
| `SerifError`, `SerifKeyError`, `SerifIndexError`, `SerifTypeError`, `SerifValueError`, `SerifEmptyReductionWarning` | Exception hierarchy and warning category. | [Exceptions](../exceptions.md) |

## Operations reached through Python syntax

The spellings below are absent from ordinary public-name completion. Python exposes the underlying special methods separately. Assume compatible operands, a mutable owner and valid selectors.

| Task | Spelling | Changes receiver? | Reading |
|---|---|---|---|
| Count positions or iterate | `len(v)`, `len(t)`, `for x in v`, `for row in t` | No | [Model](../table-model.md) |
| Test truth | `bool(v)`, `if t` | Raises on ambiguous truth | [Gotchas](../gotchas.md) |
| Read positions, slices or masks | `v[i]`, `v[a:b]`, `v[mask]`, same forms on tables for rows | No | [Indexing](../indexing.md) |
| Select columns | `t.price`, `t["price ($)"]`, `t["a", "b"]` | No. Usable dot names appear in completion. | [Naming](../naming.md) |
| Address two axes | `t[i, "x"]`, `t[mask, :]`, `t[:, 0]` | No | [Indexing](../indexing.md) |
| Write values or replace a column | `v[i] = x`, `t[mask, "x"] = x`, `t.x = replacement` | Yes. Writing through a read-out column raises. | [Mutation](../mutation.md) |
| Arithmetic and signs | `+ - * / // % **`, unary `+` and `-`, `abs(v)` | No | [Vector](../../src/serif/vector.py) |
| Compare | `== != < <= > >=` | No. Results are elementwise. | [Nulls](../null-semantics.md) |
| Logical or bitwise operations | `&`, `&#124;`, `^`, `~` | No | [Nulls](../null-semantics.md) |
| Dot or matrix product | `a @ b` | No | [Vector](../../src/serif/vector.py) |
| Combine columns | `t >> other`, `v >> other` | No | [Composition](../../src/serif/_table/columns.py) |
| Concatenate rows or values | `t << other`, `v << other` | No | [Rows](../../src/serif/_table/rows.py) |
| Append in place | `t >>= other`, `t <<= other` | Yes, aliases observe the change. | [Mutation](../mutation.md) |
| Apply and assign | `v += 1` | Rebinds a simple name. Attribute and item targets also invoke a setter. | [Mutation](../mutation.md) |

### Why the assignment target matters

```python
from serif import Table

t = Table({"x": [1, 2]})
original = t
t >>= {"y": t.x * 2}
assert t is original
assert list(original.column_names()) == ["x", "y"]

same_table = t
previous = t.x
t.x += 1
assert same_table is t
assert list(same_table.x) == [2, 3]
assert list(previous) == [1, 2]
```

The first assignment appends a column to the same table. The second writes a replacement column through the table. Keep both cases in any future review of augmented assignment.

## Named operations

These names appear in runtime completion on the indicated receivers. Each row groups operations by task. The final column points to a guide or the implementation where a guide is missing.

| Receiver | Names | Effect | Reading |
|---|---|---|---|
| Both | `shape`, `ndims`, `schema` | Inspect. A table can report no scalar schema. | [Model](../table-model.md) |
| Both | `copy`, `frozen` | Copy or inspect | [Aliasing](../aliasing.md) |
| Both | `freeze`, `alias` | Freeze or rename the receiver and return it | [Mutation](../mutation.md) |
| Both | `cast`, `to_object`, `is_type`, `is_in` | Convert or test without editing | [Vector](../../src/serif/vector.py) |
| Both | `fillna`, `dropna`, `coalesce`, `is_na` | Handle missing data without editing | [Nulls](../null-semantics.md) |
| Both | `sort_by`, `unique` | Return results. Table sorting takes a key. | [Table](../../src/serif/table.py) |
| Both | `bit_lshift`, `bit_rshift` | Shift bits without editing | [Vector](../../src/serif/vector.py) |
| Both | `first`, `last`, `count`, `sum`, `min`, `max`, `mean`, `stdev`, `all`, `any` | Reduce without editing. Check dtype and table result shape. | [Reductions](../../src/serif/_vector/reductions.py) |
| Both | `constant` | Build a fixed-value reducer | [Grouping](../joins-aggregations.md) |
| Vector | `vector_name`, `filled` | Writable name on a mutable Vector and a factory. Both names also appear on Table but raise there. | [Vector](../../src/serif/vector.py) |
| Table | `_`, `cols`, `column_names`, `T` | Inspect columns or transpose. Completion may hide `_`. | [Table](../../src/serif/table.py) |
| Table | `table_name`, `batch` | Table metadata and an editing context | [Mutation](../mutation.md) |
| Table | `rename_columns`, `drop` | Return new tables | [Naming](../naming.md) |
| Table | `left_join`, `inner_join`, `full_join`, `aggregate`, `window` | Return results without editing | [Joins and groups](../joins-aggregations.md) |
| Table | `to_dict`, `from_parquet`, `to_parquet` | Convert, construct or write a file | [Table](../../src/serif/table.py) |

## Dtype-specific names

These are additions to the common Vector vocabulary observed on sample instances. The two accessor rows show a second completion step. These operations do not edit the source values. In particular, `set_categories` returns a new categorical. A visible factory on a private subclass is recorded here for review.

**Integer** — `bit_count`, `bit_length`, `imag`, `math`, `real`, `stats`, `std`, `to_bytes`.

**Float** — `as_integer_ratio`, `hex`, `imag`, `is_integer`, `math`, `real`, `stats`, `std`.

**Boolean** — no additional names.

**Date** — `ctime`, `day`, `eomonth`, `isocalendar`, `isoformat`, `isoweekday`, `month`, `replace`, `strftime`, `timetuple`, `toordinal`, `weekday`, `year`.

**Date and time** — no additional names.

**String** — `after`, `after_last`, `before`, `before_last`, `capitalize`, `casefold`, `categorize`, `center`, `encode`, `endswith`, `expandtabs`, `find`, `format`, `format_map`, `index`, `isalnum`, `isalpha`, `isascii`, `isdecimal`, `isdigit`, `isidentifier`, `islower`, `isnumeric`, `isprintable`, `isspace`, `istitle`, `isupper`, `join`, `ljust`, `lower`, `lstrip`, `partition`, `removeprefix`, `removesuffix`, `replace`, `rfind`, `rindex`, `rjust`, `rpartition`, `rsplit`, `rstrip`, `split`, `splitlines`, `startswith`, `strip`, `swapcase`, `title`, `translate`, `upper`, `zfill`.

**Categorical string** shares the string additions except `after`, `after_last`, `before`, `before_last`, `categorize`. It also exposes `categories`, `from_values`, `isin`, `set_categories`.

**Numeric `math`** — `acos`, `acosh`, `asin`, `asinh`, `atan`, `atan2`, `atanh`, `ceil`, `comb`, `copysign`, `cos`, `cosh`, `degrees`, `dist`, `erf`, `erfc`, `exp`, `expm1`, `fabs`, `factorial`, `floor`, `fmod`, `frexp`, `fsum`, `gamma`, `gcd`, `hypot`, `isclose`, `isfinite`, `isinf`, `isnan`, `isqrt`, `lcm`, `ldexp`, `lgamma`, `log`, `log10`, `log1p`, `log2`, `modf`, `nextafter`, `perm`, `pow`, `prod`, `radians`, `remainder`, `sin`, `sinh`, `sqrt`, `tan`, `tanh`, `trunc`, `ulp`.

**Numeric `stats`** — `correlation`, `covariance`, `fmean`, `geometric_mean`, `harmonic_mean`, `linear_regression`, `mean`, `median`, `median_high`, `median_low`, `mode`, `multimode`, `pstdev`, `pvariance`, `quantiles`, `stdev`, `variance`.

## Documentation gaps

At this revision, these base Table or Vector names have no literal dot spelling in the README or top-level guides (excluding development and doctrine audit):

`T`, `bit_lshift`, `bit_rshift`, `coalesce`, `constant`, `drop`, `filled`, `from_parquet`, `is_type`, `last`, `max`, `min`, `ndims`, `schema`, `shape`, `sort_by`, `unique`.

This is a search aid. A prose explanation can exist without the spelling, and an example alone does not establish complete coverage. Start the reference review here. Check examples, ownership, return type and exceptions separately.

## Rechecking this snapshot

From a source install, compare the public names in `dir(Vector)` and `dir(Table)` with the named operations above. Include `Table._` explicitly. Then compare each instance with the base class, preserving subclass additions. For example:

```python
from serif import Table, Vector

def public(obj):
    return {name for name in dir(obj) if not name.startswith("_")}

t = Table({"price ($)": [1, 2]})
assert "price" in public(t) - public(Table)
assert "math" in public(t.price) - public(Vector)
assert "fsum" in public(t.price.math)
```

See [Vector capability lookup](../../src/serif/_vector/element_api.py) and [Table attribute lookup](../../src/serif/_table/columns.py). Repeat with a new dtype or backend when the exposed names change.
