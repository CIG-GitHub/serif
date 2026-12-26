"""Optional Rust stable argsort for int, float, bool, category, date and
datetime keys.

The compiled radix sort reproduces Python's stable multi-key ordering,
including per-key direction and null placement, and declines on NaN.
"""

from ..._execution import DECLINED
from . import _rs
from . import _USE_RUST
from ..storage import ArrayStorage
from ..storage import BoolStorage
from ..storage import sort_key_storage


_UINT8 = 2  # Booleans and one-byte category codes share the byte kernel.
_ARRAY_KINDS = {
    'q': 0, 'd': 1, 'i': 3, 'B': _UINT8,
    'H': getattr(_rs, 'SORT_UINT16', None),
    'I': getattr(_rs, 'SORT_UINT32', None),
}


def _key(storage):
    """Return (kind, values buffer, mask buffer) or None to decline."""
    storage = sort_key_storage(storage)
    if isinstance(storage, ArrayStorage):
        kind = _ARRAY_KINDS.get(storage._data.typecode)
        if kind is None:
            return None
        values = storage._data
    elif isinstance(storage, BoolStorage):
        kind, values = _UINT8, storage._data
    else:
        return None
    mask = storage._mask
    return kind, values, None if mask is None else mask._buf


def sort_indices(storages, reverse_flags, na_last):
    """Return the stable sorted row order, or ``DECLINED``."""
    if not _USE_RUST:
        return DECLINED
    n = len(storages[0])
    # An empty buffer exposes an unaligned pointer; Python sorts it instantly.
    if not n:
        return DECLINED
    keys = []
    for storage in storages:
        key = _key(storage)
        if key is None:
            return DECLINED
        keys.append(key)

    order = _rs.argsort(
        n,
        [kind for kind, _, _ in keys],
        [values for _, values, _ in keys],
        [mask for _, _, mask in keys],
        [bool(flag) for flag in reverse_flags],
        na_last,
    )
    if order is None:
        return DECLINED
    return memoryview(order).cast('q')
