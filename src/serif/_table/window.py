"""Table window aggregation orchestration and row-wise broadcast."""

from .._execution import DECLINED
from .aggregation import _grouped_numeric
from .._validation import require_table_shape
from . import grouping as _grouping


def _table_class():
    # Local import avoids a cycle while Table delegates windowing here.
    from ..table import Table
    return Table


def window(table, groupby, aggregations=None):
    """Compute partition aggregations and broadcast them to source rows."""
    Table = _table_class()
    nrows = len(table)
    if aggregations is None:
        aggregations = {}
    groupby, key_names, reductions = _grouping.plan(table, groupby, aggregations, window=True)
    if groupby and reductions:
        columns = _grouped_numeric(groupby, key_names, reductions, nrows, window=True)
        if columns is not DECLINED:
            return Table(columns)
    partition_index, row_keys = _grouping.build_partition_index(groupby, nrows, track_row_keys=True)
    group_items = list(partition_index.items())

    # copy() detaches live batch buffers and shares immutable storage.
    result_columns = [
        column.copy(name=name)
        for column, name in zip(groupby, key_names, strict=True)
    ]

    outputs = _grouping.apply_aggregations(
        table, reductions, group_items, nrows, function_name="window",
    )
    for name, values, schema in outputs:
        group_map = dict(zip(partition_index, values))
        expanded = [group_map[key] for key in row_keys]
        result_columns.append(_grouping.result_column(name, expanded, schema))

    require_table_shape(nrows, len(result_columns))
    return Table(result_columns)
