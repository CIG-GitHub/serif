"""Native compaction of non-null numeric columns."""
from array import array

from ..._execution import DECLINED
from ..storage import ArrayStorage, BoolStorage
from . import _rs, _USE_RUST


def filter_storage(storage, mask):
    if not _USE_RUST or not isinstance(storage, ArrayStorage):
        return DECLINED
    if not isinstance(mask, BoolStorage) or mask._mask is not None or storage._mask is not None:
        return DECLINED
    code = storage._data.typecode
    if code not in ('q', 'd'):
        return DECLINED
    kernel = getattr(_rs, 'filter_int64' if code == 'q' else 'filter_float64', None)
    if kernel is None:
        return DECLINED
    count = mask._selected_count
    if count is None:
        count = len(mask) - mask._data.count(0)
    output = array(code, [0]) * count
    if count:
        kernel(storage._data, mask._data, output)
    return ArrayStorage(output)
