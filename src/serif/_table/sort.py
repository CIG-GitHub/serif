"""Stable Table sorting and coordinated row permutation."""

from .._execution import DECLINED
from .._validation import type_mismatch
from ..errors import SerifTypeError
from ..errors import SerifValueError
from .._vector import dispatch as _vector_dispatch
from .._vector.selection import take_storage
from .._vector.storage import ArrayStorage
from .._vector.storage import BoolStorage
from .._vector.storage import StringStorage
from .._vector.storage import TupleStorage
from .._vector.storage import sort_key_storage
from ..vector import Vector
from .._vector.transforms import _null_sort_flag
from . import columns as _columns
from .columns import iter_columns


def _table_class():
    # Local import avoids a cycle while Table delegates sorting here.
    from ..table import Table
    return Table


def _sort_value_getter(storage):
    """Return a direct scalar accessor without snapshotting the column."""
    storage = sort_key_storage(storage)
    if isinstance(storage, ArrayStorage):
        data = storage._data
        mask = storage._mask
        if mask is None:
            return data.__getitem__

        def get_array_value(index):
            return None if mask.is_null(index) else data[index]

        return get_array_value

    if isinstance(storage, BoolStorage):
        data = storage._data
        mask = storage._mask

        def get_bool_value(index):
            if mask is not None and mask.is_null(index):
                return None
            return bool(data[index])

        return get_bool_value

    if isinstance(storage, StringStorage):
        buf = storage._buf
        offsets = storage._offsets
        mask = storage._mask

        def get_string_value(index):
            if mask is not None and mask.is_null(index):
                return None
            return buf[offsets[index]:offsets[index + 1]].decode('utf-8')

        return get_string_value

    if isinstance(storage, TupleStorage):
        return storage._data.__getitem__

    return storage.__getitem__


def _python_sort_indices(resolved, rev_flags, na_last, nrows):
    """Canonical stable multi-key sort: apply keys from last to first."""
    indices = list(range(nrows))
    for column, rev in reversed(list(zip(resolved, rev_flags))):
        get_value = _sort_value_getter(column._storage)

        def key_fn(
            index,
            get_value=get_value,
            rev=rev,
            na_last=na_last,
        ):
            value = get_value(index)
            # Compare on (flag, value): the shared null-flag rule keeps
            # nulls last/first under BOTH sort directions; `value` is only
            # compared among non-None values.
            return (_null_sort_flag(value is None, rev, na_last), value)

        indices.sort(key=key_fn, reverse=rev)
    return indices


def sort_by(table, by, reverse=False, na_last=True):
    """Return a new Table sorted by one or more keys."""
    Table = _table_class()

    if type(na_last) is not bool:
        raise SerifTypeError(type_mismatch(
            "Table.sort_by()", "na_last to be a boolean", na_last,
            hint="Use True to put missing values last or False to put them first.",
        ))

    # --- 1. Normalize `by` into a list of specs ---
    if isinstance(by, (str, Vector)):
        keys = [by]
    elif isinstance(by, (list, tuple)):
        if not by:
            raise SerifValueError("sort_by() requires at least one sort key")
        keys = list(by)
    else:
        raise SerifTypeError(
            "sort_by() expects a Vector, column name, or sequence of these; "
            f"got {type(by).__name__}"
        )

    # --- 2. Normalize `reverse` to list[bool] ---
    direction_hint = "Use True for descending or False for ascending."
    if isinstance(reverse, bool):
        rev_flags = [reverse] * len(keys)
    elif isinstance(reverse, (list, tuple)):
        if len(reverse) != len(keys):
            raise SerifValueError(
                f"reverse has length {len(reverse)}, but sort keys have "
                f"length {len(keys)}"
            )
        rev_flags = []
        for i, value in enumerate(reverse):
            if type(value) is not bool:
                raise SerifTypeError(type_mismatch(
                    "Table.sort_by()", "one boolean per sort key in reverse", value,
                    index=i, hint=direction_hint,
                ))
            rev_flags.append(value)
    else:
        raise SerifTypeError(type_mismatch(
            "Table.sort_by()", "reverse to be a boolean, a list of booleans or a tuple of booleans",
            reverse, hint=direction_hint,
        ))

    # --- 3. Resolve all keys to Vector columns from this table ---
    resolved = []
    nrows = len(table)

    for spec in keys:
        column = _columns.resolve_column(table, spec)
        if len(column) != nrows:
            raise SerifValueError(
                f"Sort key has length {len(column)}, but table has "
                f"{nrows} rows"
            )
        resolved.append(column)

    # --- 4. Build sorted row index using stable multi-key sort ---
    indices = _vector_dispatch.sort_indices(
        [column._storage for column in resolved],
        rev_flags,
        na_last,
    )
    if indices is DECLINED:
        indices = _python_sort_indices(resolved, rev_flags, na_last, nrows)

    # --- 5. Rebuild columns in sorted order ---
    # Permute through the storage protocol: preserves each column's
    # backend AND subclass (a _Category stays categorical, an int column
    # keeps ArrayStorage) with zero re-inference. The columns are freshly
    # built, so the nocopy assembly is safe.
    new_columns = [
        column._clone(take_storage(column._storage, indices))
        for column in iter_columns(table)
    ]
    return Table._from_columns_nocopy(new_columns)
