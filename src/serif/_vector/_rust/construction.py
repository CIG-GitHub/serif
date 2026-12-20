"""Speculative packing for inferred numeric lists."""
from array import array

from ..._execution import DECLINED
from ..storage import ArrayStorage
from . import _rs, _USE_RUST


def pack_dense(values, kind):
    """Return DECLINED to restart normal inference on the original input."""
    if not _USE_RUST:
        return DECLINED
    code, name = ('q', 'pack_int64') if kind is int else ('d', 'pack_float64')
    kernel = getattr(_rs, name, None)
    if kernel is None:
        return DECLINED
    output = array(code, [0]) * len(values)
    if kernel(values, output):
        return ArrayStorage(output)
    return DECLINED
