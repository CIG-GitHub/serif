# Exception Handling

Serif raises specific exception types for clear error handling.

## Exception Types

### SerifKeyError
Subclass of `KeyError`. Raised when:
- Column not found in table
- Key missing in dictionary operations

```python
from serif import SerifKeyError

try:
    column = table['missing_column']
except SerifKeyError:
    print("Column not found")
```

### SerifValueError
Subclass of `ValueError`. Raised when:
- Invalid values provided
- Mismatched lengths in operations
- Invalid join key configurations

```python
from serif import SerifValueError

try:
    table.inner_join(other, left_on=['a', 'b'], right_on=['x'])
except SerifValueError:
    print("Mismatched join key lengths")
```

### SerifTypeError
Subclass of `TypeError`. Raised when:
- Invalid types provided to type-safe vectors
- Type mismatches in operations

```python
from serif import SerifTypeError

try:
    result = typesafe_int_vector + "string"
except SerifTypeError:
    print("Type mismatch")
```

### SerifIndexError
Subclass of `IndexError`. Raised when:
- Out-of-bounds indexing
- Invalid slice operations

```python
from serif import SerifIndexError

try:
    value = vector[1000]  # index out of range
except SerifIndexError:
    print("Index out of bounds")
```

### SerifEmptyReductionWarning
Subclass of `UserWarning` — a warning, not an exception. Warned when
`all()` or `any()` find no known values (an empty vector, or one whose
values are all null): the identity is returned (`all` → `True`,
`any` → `False`, as Python's `all([])`/`any([])` answer), and this warning
flags that the verdict came from no evidence. Pass `warn_on_empty=False`
to silence it; the result is the same. In `aggregate()`/`window()`, one
warning per output column names the groups with no known values so you
can tell a data problem from a legitimately sparse group.

```python
from serif import SerifEmptyReductionWarning

flags = Vector([None, None])
flags.any()                      # False, warns SerifEmptyReductionWarning
flags.any(warn_on_empty=False)   # False — expected; silent

import warnings
warnings.simplefilter('error', SerifEmptyReductionWarning)  # raise instead, if you want it
```

See docs/null-semantics.md for the full doctrine.

## Broad Exception Catching

All custom exceptions inherit from `SerifError`:

```python
from serif import SerifError

try:
    # ... operations ...
except SerifError:
    # Catch all serif-specific errors
    pass
```

## Attribute Access

`table.missing_column` raises `AttributeError` (Pythonic behavior). 

Use `table['col']` for dictionary-style access or check existence with `'col' in table.column_names()`.


## Reading a diagnostic

When Serif can suggest a correction, look for three details in order.
The first line names the operation and its rule. The second describes
the input that failed. The last gives a way to proceed.

For example, calling `orders.left_join(shops, ["shop", "day"], "shop")`
supplies two keys on the left and one on the right.

```text
Table.left_join() expected left_on and right_on to have the same length.
Received key counts of 2 on the left and 1 on the right.
Pair each left key with a right key in the same order.
```

If both tables identify a record by shop and day, pass
`["shop", "day"]` on both sides. If only the shop identifies a record,
pass `"shop"` on both sides. Serif cannot choose the intended relationship.

Use exception classes for program logic. Wording can change, and some
errors already explain the cause in a single line. Contributors can find
the [message conventions in the development guide](development.md#writing-error-messages).
