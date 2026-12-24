# Joins & Aggregations

## Joins

Table supports three join types: `inner_join`, `left_join`, and `full_join`.

### Inner Join

Returns only rows with matching keys in both tables.

```python
left = Table({'id': [1, 2, 3], 'name': ['Alice', 'Bob', 'Charlie']})
right = Table({'id': [2, 3, 4], 'score': [85, 90, 95]})

result = left.inner_join(right, left_on='id', right_on='id')
# Returns rows for id 2 and 3
```

### Which keys appear in the result?

All three joins keep the left columns in order, followed by the remaining
right columns in order. A key pair shares one output column only when
both vectors are actual columns of their respective tables, their original
names match, and the pairing is unambiguous. Two unnamed columns can
also share a slot. In a full join the shared column carries the right key
on right-only rows.

An external vector can supply one key per row for matching. This includes
a copy of a column, even if the copy has the same name and values. External
vectors contribute no output columns and cannot replace or suppress a
stored column. Add a computed key to the table first if you want to keep it.

```python
from serif import Table, Vector

left = Table({"x": [1, 2]})
right = Table({"k": [1, 7], "z": [10, 70]})
key = Vector([1, 2], name="k")
result = left.full_join(right, left_on=key, right_on="k")
result.to_dict()
# {"x": [1, 2, None], "k": [1, None, 7], "z": [10, None, 70]}
```

For composite keys, Serif applies this rule to each pair. Repeating an
identical pair merges it once. If several same-named columns compete for
one shared slot, all those columns remain separate. Use `result.cols(i)`
to read them by position.

### Left Join

Returns all rows from the left table, with `None` for unmatched right table values.

```python
result = left.left_join(right, left_on='id', right_on='id')
# Returns all 3 left rows; id=1 has None for score
```

### Full Outer Join

Returns all rows from both tables, with `None` for unmatched values.

```python
result = left.full_join(right, left_on='id', right_on='id')
# Returns 4 rows (1, 2, 3, 4)
```

### Multiple Keys

```python
result = left.inner_join(right, 
    left_on=['year', 'month'], 
    right_on=['year', 'month'])
```

### Cardinality Expectations

Joins validate key uniqueness with `expect_left_unique` and
`expect_right_unique`. Both require Python booleans. Passing a string like
`"False"` raises `SerifTypeError`, even for empty inputs.

```python
result = left.inner_join(right,
    left_on='id',
    right_on='customer_id',
    expect_left_unique=False,   # left keys may repeat (default)
    expect_right_unique=True)   # duplicate right keys raise (default)
```

`inner_join` and `left_join` default to `expect_right_unique=True` — a
many-to-many key match raises instead of silently multiplying rows.
`full_join` defaults both flags to `False`. State the cardinality you
expect; the join enforces it.

### Null Join Keys

A join key containing `None` never matches another key. Inner joins omit
null-key rows; left and full joins retain them only as unmatched rows. For a
multi-column key, `None` in any component makes the whole key non-matching.
Repeated null keys do not violate uniqueness expectations because they cannot
produce multiple matches.

### Empty Join Results

Join columns are determined independently of matching row pairs. An inner
join with no matches therefore has zero rows but still contains the ordinary
join output: left columns followed by contributed right columns, with matched
key columns de-duplicated under the same rules as a populated join. Left and
full joins apply their usual nullable schemas to optional sides even when an
input or the result is empty.

**Complexity:** O(n + m) where n and m are table lengths. Uses hash-based lookups.

---

## Aggregations

### Aggregate: Group and Summarize

Returns **one row per group**.

```python
t = Table({
    'customer': ['A', 'B', 'A', 'C', 'B'],
    'amount': [100, 200, 150, 300, 250]
})

result = t.aggregate(
    groupby=t.customer,
    aggregations={
        'amount_sum': t.amount.sum,
        'amount_mean': t.amount.mean,
        'amount_count': t.amount.count,
    }
)
# Returns 3 rows (one per unique customer)
# Columns: customer, amount_sum, amount_mean, amount_count
```

`aggregate` and `window` preserve named keys and requested output names.
Duplicate labels raise `SerifValueError` before callbacks run, even on
empty input. This includes names formed by adding a block prefix to each
column label. Choose a distinct name or prefix to resolve a collision.
Distinct labels that share a dot accessor follow the usual ambiguity rules.
Only unnamed grouping expressions get generated names (`key`, `key2`, ...).
These skip labels and dot accessors already requested by the caller.

To aggregate the entire table without grouping, omit `groupby` (or pass `None`):

```python
result = t.aggregate(aggregations={'grand_total': t.amount.sum})
# Returns a single-row Table
```

<a id="window-running-aggregations"></a>

### Window results by group

Returns **same row count** as input, with aggregated values broadcast back per group.

```python
result = t.window(
    groupby=t.customer,
    aggregations={'amount_sum': t.amount.sum}
)
# Returns 5 rows (original row count)
# Each row gets the group's total in amount_sum
```

### Empty Aggregate and Window Results

An empty grouped `aggregate()` has zero groups and therefore zero rows, but
its schema still contains every group key and every declared aggregation
column in order. Known reducers derive their output schemas from the
operation: for example, `sum`, `first`, `mean`, `count`, and `len` retain
their appropriate dtype and nullability without needing a result value.
A custom callable whose result type cannot be known without calling it still
contributes its named column; that column's schema remains unresolved.

An empty `window()` likewise has zero rows and retains its normal projection:
the group keys followed by the declared window columns. `window()` does not
implicitly include unrelated source columns. Known reducer schemas are the
same whether the input is empty or populated.

These zero-row results remain ordinary Tables: column selection, sanitized
attribute access, joins, append, and `rename_columns()` continue to work from
the retained schema.

### Multiple Partition Keys

```python
result = t.aggregate(
    groupby=[t.year, t.month],
    aggregations={'total_revenue': t.revenue.sum}
)
```

### Null Grouping Keys

`aggregate()` and `window()` retain null grouping keys. Rows with the same
complete key—including the same `None` components—share one group. Composite
keys still use every component, so `(None, 'A')` and `(None, 'B')` are distinct
groups.

### Custom Aggregation

Pass any callable as an aggregation value. It receives the group as a `Table` and must return a scalar.

```python
from functools import reduce
from operator import mul

result = t.aggregate(
    groupby=t.category,
    aggregations={'product': lambda group: reduce(mul, group.value, 1)}
)
```

`len` is a callable too — the idiomatic row count per group:

```python
result = t.aggregate(
    groupby=t.customer,
    aggregations={'n': len},   # rows per group (counts None rows)
)
```

Note the distinction: `{'n': len}` counts group rows; `{'n': t.col.count}`
counts non-null values in a column. On nullable columns they differ.

**Complexity:** O(n) to build partitions, then O(n × k) where k is cost per group aggregation.

---

## Common Patterns

### Join + Aggregate

```python
# Join sales and customers, then aggregate by region
sales = Table({'customer_id': [1, 2, 1, 3], 'amount': [100, 200, 150, 300]})
customers = Table({'id': [1, 2, 3], 'region': ['East', 'West', 'East']})

joined = sales.left_join(customers, left_on='customer_id', right_on='id')
result = joined.aggregate(
    groupby=joined.region,
    aggregations={'total': joined.amount.sum}
)
```

<a id="window-for-running-totals"></a>

### Repeat the grand total on every row

One partition gives every row the same total. A cumulative sum would
change from row to row.

```python
t = Table({
    'date': [1, 2, 3, 4, 5],
    'sales': [100, 200, 150, 300, 250]
})

# Window over entire table (single partition via constant key)
result = t.window(
    groupby=Vector([1] * len(t)),
    aggregations={'sales_total': t.sales.sum}
)
assert list(result.sales_total) == [1000] * 5
```
