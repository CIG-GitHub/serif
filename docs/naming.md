# Naming Semantics

Names in Vector and Table are simple, non-magical metadata.

## Vector
- `vector_name` is optional
- math operations do not propagate names
- structural selection (`copy`, slice, mask, sort) preserves the name
- cast/fill/drop-null operations preserve the name
- `.alias(name)` renames a standalone vector and returns it for chaining

Names are human-facing, not structural.

A table-owned column's name is read-only along with its values. Rename through
the owner with `t.rename_columns({'old': 'new'})`; use
`t.col.copy().alias('new')` for an independent named Vector.

## Table
- each column has its own name  
- duplicate names allowed  
- every member of a collision gets an indexed accessor (below)
- attribute names are sanitized versions of original names  

### Sanitization pipeline (in order)

1. lowercase
2. runs of characters outside `[a-z0-9_]` become a single `_`
   (underscore runs are preserved: `a__b` stays `a__b`)
3. leading and trailing `_` stripped
4. empty after sanitizing → positional accessor `col<idx>_`. For a named
   column use `t.cols(idx)` to select by position regardless of its label.
5. leading digit → `c` prefix (`2023 Revenue` → `c2023_revenue`)
6. names matching `<base>__<digits>` get a trailing `_` — that shape is
   reserved for duplicate disambiguation
7. collision with a Vector/Table method or property → trailing `_`
   (for example, a column named `sum` is accessed as `.sum_`; a column named
   `name` remains `.name` because vector/table names live at `.vector_name`
   and `.table_name`)

### Duplicates

When several columns sanitize to the same accessor, bare access raises
`SerifKeyError`. All members get indexed dot accessors. The suffix is the
zero-based position in the current table, including for the first member.
Construction can warn about collisions. Lookup enforces uniqueness even
when warnings are disabled.

```python
from serif import Table

t = Table({"Price ($)": [10], "price": [20]})
t.price__0[0]       # 10
t.price__1[0]       # 20
t["Price ($)"][0]   # 10, a unique original name
t[0, 1] = 25        # writes to the second column
```

Here `t.price`, `t["price"]` and `t[0, "price"] = 25` all raise. String
selectors consider exact labels and case-insensitive accessors together.
Two spellings for the same position count once. The rule applies to rows,
deferred tables, projections, sorting, joins, grouping, rename and drop.
Use `t.rename_columns({0: "list_price"})` to make future access unique.

Indexed dot syntax checks the base name at the requested position.
If a third column is literally named `price__1`, its dot spelling is
`.price__1_`. The string `"price__1"` then has two interpretations and
raises. Use `t.price__1` for position 1 or `t.cols(2)` for the literal
column. The schema view `t._` shows usable dot accessors.

## Practical consequences
- weird user-provided column names are allowed
- dot-access provides ergonomic access without polluting data semantics
- exact and sanitized names resolve identically in one- and two-axis access
- users rename columns owner-first with `Table.rename_columns()`

