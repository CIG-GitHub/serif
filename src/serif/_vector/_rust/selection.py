"""Native filtering and padded gathers."""
from array import array

from ..._execution import DECLINED
from ..nullable import BitMask
from ..storage import ArrayStorage, BoolStorage, _TemporalStorage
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


_TAKE = {'q': 'take_int64', 'i': 'take_int32', 'd': 'take_float64', 'B': 'take_bool'}


def take_pad_storage(storage, indices):
    """Gather fixed-width values with negative indices padded as null."""
    if not _USE_RUST or not isinstance(indices, memoryview) or not len(indices):
        return DECLINED
    if indices.format != 'q' or indices.ndim != 1 or not indices.c_contiguous:
        return DECLINED
    if isinstance(storage, _TemporalStorage):
        data, wrap = storage._ticks, type(storage)
    elif isinstance(storage, BoolStorage):
        data, wrap = storage._data, BoolStorage.from_raw
    elif isinstance(storage, ArrayStorage):
        data, wrap = storage._data, ArrayStorage
    else:
        return DECLINED
    code = 'B' if isinstance(storage, BoolStorage) else data.typecode
    kernel = getattr(_rs, _TAKE.get(code, ''), None)
    if kernel is None or not len(data):
        return DECLINED
    n = len(indices)
    output = bytearray(n) if code == 'B' else array(code, [0]) * n
    mask = storage._mask
    bits = kernel((data, None if mask is None else mask._buf, indices), output)
    return wrap(output, None if bits is None else BitMask(bytearray(bits), n))
