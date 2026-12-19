"""Speculative packing for inferred numeric lists."""
from array import array

from ..storage import ArrayStorage
from . import _rs, _USE_RUST


def pack_dense(values, kind):
    """Return None to restart normal inference on the original input."""
    if not _USE_RUST:
        return None
    code, name = ('q', 'pack_int64') if kind is int else ('d', 'pack_float64')
    kernel = getattr(_rs, name, None)
    if kernel is None:
        return None
    output = array(code, [0]) * len(values)
    if kernel(values, output):
        return ArrayStorage(output)
    return None
