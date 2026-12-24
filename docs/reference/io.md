# File functions

[API reference](README.md) · [Table export](table.md#export-and-parquet)

### `read_csv(file, *, delimiter=',', has_header=True, encoding='utf-8-sig', infer=True)`

Return a Table from a path or readable text stream. Set `has_header=False`
when the first record is data. Inference trims fields, treats blanks as
`None` and parses numbers. Disable inference to preserve identifiers,
whitespace and empty strings. Quoting is CSV syntax in either mode.
Short records get `None` padding. Extra fields raise an error.

```python
from io import StringIO
from serif import read_csv

t = read_csv(StringIO("id,notes\n007,\n008\n"), infer=False)
assert t.to_dict() == {"id": ["007", "008"], "notes": ["", None]}
```

### `read_parquet(path)` and `Table.from_parquet(path)`

Return a Table. Reading the footer establishes names and shape. Column values
load on demand. A Boolean filter can narrow subsequent column reads. Keep
the file readable and unchanged while any columns are still deferred.
See [Parquet reads](../performance.md#parquet-reads).

### `write_parquet(table, path)` and `t.to_parquet(path)`

Write a Table to a file and return `None`. Unsupported column types or
timestamp semantics can raise. Use naive datetimes with `fold=0` for timestamps.

```python
from pathlib import Path
from tempfile import TemporaryDirectory
from serif import Table, read_parquet, write_parquet

with TemporaryDirectory() as folder:
    path = str(Path(folder) / "sales.parquet")
    write_parquet(Table({"units": [2, 5]}), path)
    sales = read_parquet(path)
    assert list(sales.units) == [2, 5]
```
