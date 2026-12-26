# serif
![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)
[![Tests](https://github.com/CIG-GitHub/serif/actions/workflows/tests.yml/badge.svg)](https://github.com/CIG-GitHub/serif/actions/workflows/tests.yml)

*Python in, Python out. Allowed to raise, not allowed to lie.*

Serif is typed vectors and tables for Python, built around two promises: touching your data should feel like ordinary Python, and ambiguous operations should fail loudly.

Values stay Python values — `int`, `float`, `str`, `date`, `None` — so there is nothing to convert, unwrap, or remember. And serif does not silently coerce, mutate, or guess. When an operation has no clear meaning, it raises.

A Table is a Vector of equal-length column Vectors. You can read it row by row
and compute with it column by column.

## 30-Second Example

```python
from serif import Table

t = Table({
    "price ($)": [10, 20, 30],
    "quantity":  [4, 5, 6]
})

t >>= {'total': t.price * t.quantity}
t >>= {'tax': t.total * 0.1}

print(t)
```

```text
'price ($)'   quantity   total      tax
     .price  .quantity  .total     .tax
      [int]      [int]   [int]  [float]
         10          4      40      4.0
         20          5     100     10.0
         30          6     180     18.0

# 3×4 table <int, float>
```

## One rule for Vectors and Tables

A pointwise operation keeps the shape of its input. A reduction such as
`sum()` consumes the innermost dimension. On a Table, that dimension runs
down each column.

```python
from serif import Table

t = Table({"x": [1, 3, 5], "y": [2, 4, 6]})

assert list(t[1]) == [3, 4]           # Read the second row
assert (t + 1).shape == (3, 2)        # Transform every value
assert list(t.sum()) == [9, 12]       # One total per column
assert t.sum().sum() == 21            # Reduce the resulting Vector
```

Each column owns its type and can use specialized storage. That lets Serif
speed up a Vector operation and reuse it across a Table. See the
[design invariants](docs/invariants.md#recursive-algebra) for the rules
that also apply when a dimension is empty.

## Installation

```bash
pip install serif
```

Serif has no required runtime dependencies. Pure Python defines the
semantics. Optional Rust, NumPy and PyArrow accelerators must preserve
that contract or fall back to Python.

[Ordinary floating-point reductions](docs/invariants.md#15-floating-point-reductions)
may round differently across backends. With severe cancellation the difference
can be large. Use `v.math.fsum()` for Python's high-accuracy summation.

```bash
pip install "serif[numpy]"
pip install "serif[pyarrow]"
pip install "serif[numpy,pyarrow]"
```

## Quickstart

For a five-minute walkthrough, try [Which coffee shop sold more?](docs/tutorials/coffee-sales.md)
You’ll read a CSV, check a missing quantity and compare sales by shop.

### Vectors

```python
from serif import Vector

a = Vector([1, 2, 3, 4, 5])

a * 2         # 2, 4, 6, 8, 10
a > 3         # False, False, False, True, True
a[a > 3]      # 4, 5 — boolean masks filter
a.sum()       # 15 — a plain Python int
```

### Tables

```python
from serif import Table

t = Table({
    "first name": ["ann", "bo", "cy"],
    "price ($)":  [10, 20, 30],
})

t.price * 2                    # names sanitize for dot access
t >>= {'total': t.price * 2}   # add a column
t[t.price > 15]                # masks filter rows

print(t._)                     # what do I have again?
```

```text
.first_name   str   'first name'
.price        int   'price ($)'
.total        int
```

### None means missing

Element-wise, unknown in is unknown out. Aggregates summarize what you know.

```python
v = Vector([10, None, 30])

v + 1        # 11, None, 31
v > 15       # False, None, True
v.sum()      # 40
len(v)       # 3
```

### Joins and aggregation

```python
customers = Table({'id': [1, 2, 3], 'name': ['Ann', 'Bo', 'Cy']})
scores    = Table({'id': [2, 3, 4], 'score': [85, 90, 95]})

customers.inner_join(scores, left_on='id', right_on='id')
# id, name, score — matched key columns are not duplicated

sales = Table({'customer': ['A', 'B', 'A'], 'amount': [100, 200, 150]})

totals = sales.aggregate(
    groupby=sales.customer,
    aggregations={'total': sales.amount.sum, 'n': len},
)
print(totals)
```

```text
customer  total      n
[str]     [int]  [int]
'A'         250      2
'B'         200      1

# 2×3 table <int, str>
```

### CSV and Parquet

```python
from serif import read_csv, read_parquet

t = read_csv("sales.csv")        # types inferred, headers sanitized for dot access
t.to_parquet("sales.parquet")    # sales.csv has integer id and amount columns
u = read_parquet("sales.parquet")
large_sales = u[u.amount >= 100]      # remaining columns load through this mask
```

`read_csv` trims data fields, maps blank values to `None` and infers numbers.
Use `read_csv("sales.csv", infer=False)` to keep every decoded field as text,
including whitespace, empty strings and numeric spellings. CSV quotes are
syntax in both modes. A blank record has zero fields. Short records are
padded with `None`, so `a,` and `a` differ in text mode with two columns.
Both modes follow Python's strict CSV parsing rules and reject extra fields.
Numeric inference rejects overflow to infinity and underflow to zero.
Ordinary decimal rounding follows Python float semantics.

`read_parquet` reads the footer first and materializes columns only when they
are touched. Boolean filtering stays ordinary Serif filtering: the concrete
mask is carried into columns that have not been read yet, so the first fully
materialized table can be the filtered one. Keep the source file readable and
unchanged until the table has materialized.

## Documentation

[Browse the documentation](docs/README.md) or look up a call in the
[API reference](docs/reference/README.md).

- [Select rows and columns](docs/indexing.md) or [edit values](docs/mutation.md).
- [Handle missing data](docs/null-semantics.md) or [join and summarize tables](docs/joins-aggregations.md).
- [Look up an exception](docs/exceptions.md) or [check common surprises](docs/gotchas.md).
- [Understand the table model](docs/table-model.md) or [set up a development environment](docs/development.md).

## License

MIT

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md) and [CODE_OF_CONDUCT.md](CODE_OF_CONDUCT.md).
