"""Fused numeric reductions for native integer and composite grouping keys."""
from array import array

from ..._execution import DECLINED
from ..._vector.storage import ArrayStorage, StringStorage
from . import _rs, _USE_RUST


def _mask(storage):
    return None if storage._mask is None else storage._mask._buf


def _groups(keys):
    if not _USE_RUST or not hasattr(_rs, 'IntGroups'):
        return DECLINED
    if not keys:
        return DECLINED
    if all(isinstance(k, ArrayStorage) and k._data.typecode == 'q' for k in keys):
        if len(keys) == 1:
            return _rs.IntGroups(keys[0]._data, _mask(keys[0]))
        if all(k._mask is None for k in keys) and hasattr(_rs.IntGroups, 'composite'):
            groups = _rs.IntGroups.composite([k._data for k in keys])
            return DECLINED if groups is None else groups

    if len(keys) < 2 or not hasattr(_rs.IntGroups, 'mixed'):
        return DECLINED
    columns = []
    for key in keys:
        if isinstance(key, StringStorage):
            columns.append((None, (key._buf, key._offsets), _mask(key)))
        elif isinstance(key, ArrayStorage) and key._data.typecode == 'q':
            columns.append((key._data, None, _mask(key)))
        else:
            return DECLINED
    groups = _rs.IntGroups.mixed(columns)
    return DECLINED if groups is None else groups


def grouped_numeric(keys, sources, *, need_sizes, window=False):
    if any(not isinstance(s, ArrayStorage) or s._data.typecode not in ('q', 'd')
           for s in sources):
        return DECLINED

    groups = _groups(keys)
    if groups is DECLINED:
        return DECLINED
    results = []
    sizes = None
    for storage in sources:
        reduce = groups.integers if storage._data.typecode == 'q' else groups.floats
        result = reduce(storage._data, _mask(storage))
        if result is None:
            return DECLINED
        results.append(result)
        # Every row contributes to the count of an unmasked column.
        if need_sizes and storage._mask is None:
            sizes = result[1]
    if need_sizes and sizes is None:
        if not hasattr(groups, 'sizes'):
            return DECLINED
        sizes = groups.sizes()
    if not window:
        return groups.first, results, sizes
    # Share one packed index across all output columns, including nullable means.
    if not hasattr(groups, 'write_ids'):
        return DECLINED
    ids = array('q', [0]) * len(keys[0])
    groups.write_ids(ids)
    return memoryview(ids), results, sizes


def first_indices(keys):
    groups = _groups(keys)
    return DECLINED if groups is DECLINED else groups.first
