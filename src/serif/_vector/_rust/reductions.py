"""Optional reductions for native int64 and float64 buffers."""

from ..._execution import DECLINED
from ..storage import ArrayStorage
from . import _rs, _USE_RUST


def sum_int(storage):
    if not _USE_RUST or not isinstance(storage, ArrayStorage):
        return DECLINED
    if storage._data.typecode != 'q' or not hasattr(_rs, 'int_sum'):
        return DECLINED
    if not len(storage):
        return 0
    mask = storage._mask
    return _rs.int_sum(storage._data, None if mask is None else mask._buf)


def reduce_float(storage, *, mean):
    if not _USE_RUST or not isinstance(storage, ArrayStorage):
        return DECLINED
    if storage._data.typecode != 'd':
        return DECLINED
    # Empty Python arrays can expose unaligned pointers to PyBuffer.
    if not len(storage):
        return None if mean else 0.0
    mask = storage._mask
    result = _rs.float_sum(storage._data, None if mask is None else mask._buf)
    if result is None:
        return DECLINED
    total, count = result
    if mean:
        return total / count if count else None
    return total
