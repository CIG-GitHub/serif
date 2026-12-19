"""Fused numeric reductions for a single native int64 grouping key."""
from ..._execution import DECLINED
from ..._vector.storage import ArrayStorage
from . import _rs, _USE_RUST


def _mask(storage):
    return None if storage._mask is None else storage._mask._buf


def grouped_numeric(key, sources):
    if not _USE_RUST or not hasattr(_rs, 'IntGroups'):
        return DECLINED
    if not isinstance(key, ArrayStorage) or key._data.typecode != 'q':
        return DECLINED
    if any(not isinstance(s, ArrayStorage) or s._data.typecode not in ('q', 'd')
           for s in sources):
        return DECLINED

    groups = _rs.IntGroups(key._data, _mask(key))
    results = []
    for storage in sources:
        reduce = groups.integers if storage._data.typecode == 'q' else groups.floats
        result = reduce(storage._data, _mask(storage))
        if result is None:
            return DECLINED
        results.append(result)
    return groups.first, results
