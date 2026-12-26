# Typed vectors

[API reference](README.md) · [Vector](vector.md) · [Numeric vectors](numeric.md)

The vector's type determines which additional attributes appear in
`dir(v)`. Inspect `v.schema()` to check the inferred type. Scalar methods
listed below run on each known value and return a Vector. Missing
positions stay missing. Scalar errors such as an absent substring for
`index` can stop the operation.

## Strings

```python
from serif import Vector

labels = Vector(["US-West", "US-East", None])
assert list(labels.before("-")) == ["US", "US", None]
assert list(labels.after("-").lower()) == ["west", "east", None]
assert labels.count() == 2
assert list(labels.count("US")) == [1, 1, None]
```

`count()` counts known positions. `count(sub[, start[, end]])` counts
occurrences in each string. The other string operations below are
elementwise. Square brackets in signatures mark optional arguments.

| Task | Methods |
|---|---|
| Extract around a separator | `before(sep)`, `after(sep)` use the first match. `before_last(sep)`, `after_last(sep)` use the last. |
| Change case | `capitalize()`, `casefold()`, `lower()`, `upper()`, `swapcase()`, `title()` |
| Remove characters or affixes | `strip(chars=None)`, `lstrip(chars=None)`, `rstrip(chars=None)`, `removeprefix(prefix)`, `removesuffix(suffix)` |
| Search | `find(sub[, start[, end]])`, `rfind`, `index`, `rindex` use the same bounds. The find variants return −1 on a miss. |
| Check boundaries | `startswith(prefix[, start[, end]])`, `endswith(suffix[, start[, end]])` |
| Classify | `isalnum()`, `isalpha()`, `isascii()`, `isdecimal()`, `isdigit()`, `isidentifier()`, `islower()`, `isnumeric()`, `isprintable()`, `isspace()`, `istitle()`, `isupper()` |
| Split | `partition(sep)`, `rpartition(sep)`, `split(sep=None, maxsplit=-1)`, `rsplit(sep=None, maxsplit=-1)`, `splitlines(keepends=False)` |
| Combine or substitute | `join(iterable)` uses each element as a separator. `replace(old, new[, count])`, `translate(table)` |
| Align | `center(width[, fillchar])`, `ljust(width[, fillchar])`, `rjust(width[, fillchar])`, `zfill(width)`, `expandtabs(tabsize=8)` |
| Format or encode | `format(*args, **kwargs)`, `format_map(mapping)`, `encode(encoding="utf-8", errors="strict")` |

Without a separator match, `before` and `after_last` return the original
string. `after` and `before_last` return an empty string.

## Categories

`s.categorize(categories=None)` returns a categorical Vector. The default
order is first appearance of known strings. An explicit sequence must
contain each observed string and cannot contain duplicates or `None`.

Serif sizes the integer codes to the full category list, including unused
labels. Up to 256 categories use one byte per value and up to 65,536 use
two. Larger lists use four or eight bytes. Nulls use a separate validity
bitmap. Changing the category list can change the code width without
changing the decoded values.

| Expression | Result |
|---|---|
| `c.categories` | Ordered tuple of labels |
| `c.set_categories(categories)` | New categorical with revised ordering or membership. Removing a label still in use raises. |
| `c.sort_by(reverse=False, na_last=True)` | Values in category order |
| `c.isin(values)` | Membership mask with False at missing positions, even if `None` is in the set |
| `c.is_in(members)` | Standard [Vector membership](vector.md#membership-and-types) with explicit missing-value matching |

Completion also exposes `from_values(values, categories, *, name=None)` on
the concrete categorical class. Use `categorize` to construct categories
from a string Vector without importing implementation classes.

```python
from serif import Vector

c = Vector(["low", None, "high"]).categorize(["high", "low"])
assert list(c.sort_by()) == ["high", "low", None]
assert list(c.isin(["high"])) == [False, False, True]
assert list(c.is_in(["high"])) == [False, None, True]
```

## Dates

For vectors of `datetime.date` values, read `year`, `month` and `day` as
properties. Add or subtract an integer for a whole-day offset, or pass
a `timedelta` to use its days component. These date-specific names need
not appear on datetime vectors.

| Task | Methods |
|---|---|
| Calendar boundaries | `eomonth()` returns the last date in each value's month. |
| Week and calendar | `weekday()` starts Monday at 0. `isoweekday()` starts at 1. `isocalendar()` returns ISO year, week and weekday. |
| Format | `isoformat()`, `strftime(format)`, `ctime()` |
| Convert or adjust | `toordinal()`, `timetuple()`, `replace(year=..., month=..., day=...)` |

```python
from datetime import date
from serif import Vector

days = Vector([date(2024, 2, 3), None])
assert list(days.month) == [2, None]
assert list(days.eomonth()) == [date(2024, 2, 29), None]
```
