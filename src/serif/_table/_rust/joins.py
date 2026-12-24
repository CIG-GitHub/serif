"""Optional Rust physical implementation for integer Table joins.

One compiled probe covers every cardinality and outer-join shape, including
nullable keys (nulls never match), with the pure probe's row order and
duplicate diagnostics. int64 keys and int32 keys (date32 day ticks) each
have their own entry point; both sides must share one width.
"""

from array import array

from ..._vector.nullable import BitMask
from ..._execution import DECLINED
from ..._vector.storage import ArrayStorage, tick_pair
from . import _rs
from . import _USE_RUST


def _keys(storage):
    if isinstance(storage, ArrayStorage) and storage._data.typecode in ('q', 'i'):
        mask = storage._mask
        return storage._data, None if mask is None else mask._buf
    return None


def probe_composite(left, right, expect_left_unique, expect_right_unique,
                    keep_unmatched_left, keep_unmatched_right):
    """Pack unmasked int64 components when their joint domain fits."""
    kernel = getattr(_rs, 'join_probe_composite', None)
    if not _USE_RUST or kernel is None:
        return DECLINED
    for storage in (*left, *right):
        if (not isinstance(storage, ArrayStorage) or storage._data.typecode != 'q'
                or storage._mask is not None or not len(storage)):
            return DECLINED
    result = kernel(
        [column._data for column in left],
        [column._data for column in right],
        expect_left_unique, expect_right_unique,
        keep_unmatched_left, keep_unmatched_right,
    )
    if result is None:
        return DECLINED
    return 'ok', memoryview(result[0]).cast('q'), memoryview(result[1]).cast('q')


def probe_int64(
    left_storage,
    right_storage,
    expect_left_unique,
    expect_right_unique,
    keep_unmatched_left,
    keep_unmatched_right,
):
    """Run the compiled int64 / int32 hash probe, or return ``DECLINED``."""
    if not _USE_RUST:
        return DECLINED
    left = _keys(left_storage)
    right = _keys(right_storage)
    if left is None or right is None:
        return DECLINED
    typecode = left_storage._data.typecode
    if right_storage._data.typecode != typecode:
        return DECLINED
    # An empty array exposes an unaligned buffer pointer; Python handles
    # empty sides instantly anyway.
    if not len(left_storage) or not len(right_storage):
        return DECLINED

    probe = _rs.join_probe_int64 if typecode == 'q' else _rs.join_probe_int32
    result = probe(
        *left,
        *right,
        expect_left_unique,
        expect_right_unique,
        keep_unmatched_left,
        keep_unmatched_right,
    )
    if result is None:
        return DECLINED
    if result[0] == 'ok':
        # Zero-copy int64 views; every gather path accepts a sequence.
        return 'ok', memoryview(result[1]).cast('q'), memoryview(result[2]).cast('q')
    if result[0] == 'right_dup':
        return 'right_dup', (result[1],), result[2]
    return 'left_dup', (result[1],), None


def coalesce(left, right, li, ri):
    """Combine keys using the native probe's contiguous row indices."""
    if not _USE_RUST or not isinstance(li, memoryview) or not isinstance(ri, memoryview):
        return DECLINED
    ticks = tick_pair(left, right)
    wrap = ArrayStorage
    if ticks is not None:
        wrap = type(left)
        left, right = ticks
    a, b = _keys(left), _keys(right)
    if a is None or b is None or a[0].typecode != b[0].typecode or not len(li):
        return DECLINED
    code = a[0].typecode
    kernel = getattr(_rs, 'coalesce_int64' if code == 'q' else 'coalesce_int32', None)
    if kernel is None:
        return DECLINED
    output = array(code, [0]) * len(li)
    bits = kernel((*a, li), (*b, ri), output)
    mask = None if bits is None else BitMask(bytearray(bits), len(li))
    return wrap(output, mask)
