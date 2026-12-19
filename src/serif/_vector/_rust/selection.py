"""Native compaction of non-null numeric columns."""
from array import array

from ..._execution import DECLINED
from ..storage import ArrayStorage, BoolStorage
from . import _rs, _USE_RUST


def filter_storage(storage, mask):
    if not _USE_RUST or not isinstance(storage, ArrayStorage):
        return DECLINED
    if isinstance(mask, list):
        mask = BoolStorage(bytearray(mask))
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
    if code == 'q' and count and hasattr(_rs, 'masked_int_sum'):
        return FilteredIntStorage(storage._data, mask._data, count)
    output = array(code, [0]) * count
    if count:
        kernel(storage._data, mask._data, output)
    return ArrayStorage(output)


class FilteredIntStorage(ArrayStorage):
    """Keep immutable inputs until a consumer needs contiguous values."""

    __slots__ = ('pending',)

    def __init__(self, values, mask, count):
        self._mask = None
        self.pending = (values, mask, count)

    def __len__(self):
        pending = self.pending
        return pending[2] if pending is not None else len(self._data)

    def __getattr__(self, name):
        # The inherited _data slot is unset until the first physical read.
        if name != '_data':
            raise AttributeError(name)
        pending = self.pending
        if pending is not None:
            values, mask, count = pending
            output = array('q', [0]) * count
            _rs.filter_int64(values, mask, output)
            self._data = output
            self.pending = None
        return self._data

    def __reduce__(self):
        return ArrayStorage, (self._data, self._mask)
