"""Table aggregation orchestration and result construction."""

from .._execution import DECLINED
from .._vector.selection import take_storage
from .._vector.storage import storage_from_dense_numeric
from .._vector import Schema
from .._validation import require_table_shape
from ..errors import SerifValueError
from ..vector import Vector
from . import dispatch as _dispatch
from . import grouping as _grouping


def _table_class():
    # Local import avoids a cycle while Table delegates aggregation here.
    from ..table import Table
    return Table


def _group_mean(total, count):
    if not count:
        return None
    # stats.mean preserves an integral result for integral inputs.
    if type(total) is int and total % count == 0:
        return total // count
    return total / count


def _grouped_numeric(keys, key_names, reductions, nrows, *, window=False):
    """Plan one pass per distinct storage, retaining requested output order."""
    if not nrows:
        return DECLINED
    slots = {}
    sources = []
    outputs = []
    need_sizes = False
    for name, function, source, method, accessor in reductions:
        if function is len:
            need_sizes = True
            outputs.append((name, 'len', None))
            continue
        if accessor is not None and (accessor, method) != ('stats', 'mean'):
            return DECLINED
        if source is None or method not in ('sum', 'mean', 'count') or source.ndims() != 1:
            return DECLINED
        if len(source) != nrows:
            return DECLINED
        storage = source._storage
        slot = slots.setdefault(id(storage), len(sources))
        if slot == len(sources):
            sources.append(storage)
        outputs.append((name, method, slot))

    result = _dispatch.grouped_numeric([k._storage for k in keys], sources, need_sizes=need_sizes)
    if result is DECLINED:
        return DECLINED
    groups, results, sizes = result
    if window:
        ids = getattr(groups, 'ids', None)
        if ids is None:
            return DECLINED
        columns = [k.copy(name=name) for k, name in zip(keys, key_names, strict=True)]
    else:
        first = groups.first
        columns = [key._clone(take_storage(key._storage, first), name=name)
                   for key, name in zip(keys, key_names, strict=True)]
    for name, method, slot in outputs:
        if method == 'len':
            values = sizes
        else:
            totals, counts = results[slot]
            if method == 'mean':
                values = [_group_mean(t, n) for t, n in zip(totals, counts, strict=True)]
                columns.append(Vector(values, name=name))
                continue
            values = totals if method == 'sum' else counts
        kind = type(values[0])
        storage = storage_from_dense_numeric(values, kind)
        columns.append(Vector._from_storage(storage, Schema(kind, False), name=name))
    if window:
        for i in range(len(keys), len(columns)):
            column = columns[i]
            columns[i] = column._clone(take_storage(column._storage, ids))
    return columns


def _grouped_sums(key, key_name, reductions, nrows):
    """Try the sum-only backend after fused numeric execution declines."""
    sources = []
    for reduction in reductions:
        if reduction.method != 'sum' or reduction.accessor is not None:
            return DECLINED
        _grouping.check_length(reduction, nrows)
        source = reduction.source
        if source.ndims() != 1:
            return DECLINED
        sources.append((source.schema(), source._storage))

    result = _dispatch.grouped_sums((key.schema(), key._storage), sources)
    if result is DECLINED:
        return DECLINED
    (schema, storage), sums = result
    columns = [Vector._from_storage(storage, schema, name=key_name)]
    for reduction, (schema, storage) in zip(reductions, sums, strict=True):
        columns.append(Vector._from_storage(
            storage, Schema(schema.kind, False), name=reduction.name,
        ))
    return columns


def _wrap_group_key_column(values, source_column, name):
    """Wrap group keys with their source column's known schema."""
    if not values:
        return source_column._clone(
            source_column._storage.slice(slice(0, 0)),
            name=name,
        )
    return _grouping.result_column(name, values, source_column.schema())


def aggregate(table, groupby=None, aggregations=None):
    """Group rows by partition keys and compute scalar aggregations."""
    Table = _table_class()
    nrows = len(table)

    # The aggregations dict may be passed as the first positional argument.
    if isinstance(groupby, dict):
        if aggregations is not None:
            raise SerifValueError("Provide aggregations only once.")
        aggregations = groupby
        groupby = None

    if aggregations is None:
        aggregations = {}

    whole_table = groupby is None
    groupby, key_names, reductions = _grouping.plan(
        table, [] if whole_table else groupby, aggregations,
    )
    if groupby and reductions:
        columns = _grouped_numeric(groupby, key_names, reductions, nrows)
        if columns is DECLINED and len(groupby) == 1:
            columns = _grouped_sums(groupby[0], key_names[0], reductions, nrows)
        if columns is not DECLINED:
            return Table(columns)

    if whole_table:
        partition_index = {(): range(nrows)}
    else:
        partition_index, _ = _grouping.build_partition_index(groupby, nrows)
    group_items = list(partition_index.items())

    result_columns = [
        _wrap_group_key_column([key[i] for key, _ in group_items], column, key_names[i])
        for i, column in enumerate(groupby)
    ]
    outputs = _grouping.apply_aggregations(
        table, reductions, group_items, nrows, function_name="aggregate",
    )
    for name, values, schema in outputs:
        result_columns.append(_grouping.result_column(name, values, schema))

    require_table_shape(len(group_items), len(result_columns))
    return Table(result_columns)
