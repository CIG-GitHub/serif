"""Shared Table partitioning and grouped aggregation evaluation."""

import warnings
from collections import namedtuple

from .._execution import DECLINED
from .._vector import Schema
from .._vector.reductions import VERDICT_IDENTITY
from .._vector.reductions import known_verdict
from .._vector.selection import take_storage
from .._vector.storage import _TemporalStorage
from ..errors import SerifEmptyReductionWarning
from ..errors import SerifTypeError
from ..errors import SerifValueError
from ..naming import _sanitize_user_name
from ..vector import Vector
from . import columns as _columns
from . import dispatch as _dispatch
from ._python import grouping as _python_grouping
from .columns import iter_columns


def _table_class():
    # Local import avoids a cycle while Table delegates grouping here.
    from ..table import Table
    return Table


def _block_name(prefix, name, index):
    base = name if name is not None else f"col{index}_"
    return f"{prefix}{base}"


_Reduction = namedtuple(
    '_Reduction', 'name function source method accessor', defaults=(None, None, None)
)


def _plan_reduction(name, function):
    """Resolve a bound method once. Keep the original callable for general evaluation."""
    owner = getattr(function, '__self__', None)
    if isinstance(owner, Vector):
        return _Reduction(name, function, owner, function.__name__)
    source = getattr(owner, '_serif_bound_vector', None)
    accessor = getattr(owner, '_serif_accessor_name', None)
    if isinstance(source, Vector) and accessor is not None:
        return _Reduction(name, function, source, function.__name__, accessor)
    return _Reduction(name, function)


def plan(table, groupby, aggregations, *, window=False):
    """Resolve and validate the output layout before callbacks or acceleration."""
    if isinstance(groupby, (str, Vector)):
        groupby = [groupby]
    keys = [_columns.resolve_column(table, spec) for spec in groupby]
    used = set()

    def reserve(name):
        if name in used:
            raise SerifValueError(
                f"Duplicate output name {name!r}. Rename a grouping key "
                "or choose a different aggregation name or block prefix."
            )
        used.add(name)

    for key in keys:
        if key._name is not None:
            reserve(key._name)
    reductions = []
    for name, function in aggregations.items():
        reduction = _plan_reduction(name, function)
        reductions.append(reduction)
        if not window and reduction.source is not None and reduction.source.ndims() == 2:
            for index, column in enumerate(reduction.source._schema_columns()):
                reserve(_block_name(name, column._name, index))
        else:
            reserve(name)

    # Only unnamed keys need generated labels. Reserve user labels first.
    if any(key._name is None for key in keys):
        used.update({_sanitize_user_name(label) for label in used if label is not None})
    names = []
    number = 1
    for key in keys:
        name = key._name
        if name is None:
            while True:
                name = "key" if number == 1 else f"key{number}"
                number += 1
                if name not in used:
                    used.add(name)
                    break
        names.append(name)
    nrows = len(table)
    for index, key in enumerate(keys):
        if len(key) != nrows:
            label = "Partition key" if window else "groupby key"
            raise SerifValueError(
                f"{label} at index {index} has length {len(key)}, "
                f"but table has {nrows} rows."
            )
    return keys, names, reductions


def build_partition_index(keys, nrows, *, track_row_keys=False):
    """Bucket planned keys in first-appearance order."""
    storages = [key._storage for key in keys]
    if len(storages) == 1 and not track_row_keys:
        storage = storages[0]
        # Date/datetime keys bucket as their int ticks.
        temporal = isinstance(storage, _TemporalStorage)
        key_storage = storage.tick_view() if temporal else storage
        result = _dispatch.group_single_key(key_storage)
        if result is not DECLINED:
            if temporal:
                # Keys come back as ticks: box one value per group.
                result = {
                    (storage._box(tick),): rows
                    for (tick,), rows in result.items()
                }
            return result, None
    return _python_grouping.bucket_rows(
        storages,
        nrows,
        track_row_keys=track_row_keys,
    )


def _make_group_slicer(source_column):
    """Return a schema-aware slicer for one aggregation source column."""
    schema = source_column.schema()
    typed = schema is not None
    storage = source_column._storage

    def slicer(row_indices, name):
        if typed and isinstance(row_indices, range) and row_indices == range(len(storage)):
            # A whole-table group already has the right immutable storage.
            return source_column._clone(storage, name=name)
        if typed:
            return source_column._clone(
                take_storage(storage, row_indices),
                name=name,
            )
        values = [storage[index] for index in row_indices]
        return Vector(values, name=name)

    return slicer


def _reject_nonscalar(aggregation_name, value, detail, function_name):
    """Enforce aggregate()/window()'s flat-result contract."""
    if isinstance(value, Vector):
        raise SerifTypeError(
            f"aggregations['{aggregation_name}']: {detail} returned a "
            f"non-scalar (Vector) value. {function_name}() is flat-only -- "
            "every cell must be a scalar. For a per-column block use "
            "t[cols].<method>."
        )


def _known_reduction_schema(source, method_name, accessor_name):
    """Return an operation-derived scalar schema, or None if unresolved.

    This describes reducers whose result kind does not require observing a
    group value. Callers remain responsible for deciding when to prefer this
    static schema over ordinary result-value inference.
    """
    source_schema = source.schema()

    if accessor_name is None:
        if method_name == 'count':
            return Schema(int, False)
        if method_name in ('all', 'any'):
            return Schema(bool, False)
        if source_schema is None:
            return None
        if method_name in ('first', 'last', 'min', 'max'):
            return Schema(source_schema.kind, source_schema.nullable)
        if method_name == 'sum':
            if source_schema.kind is bool:
                return Schema(int, False)
            if source_schema.kind in (int, float, complex):
                return Schema(source_schema.kind, False)
            return None
        if method_name == 'mean':
            if source_schema.kind in (bool, int, float):
                return Schema(float, source_schema.nullable)
            if source_schema.kind is complex:
                return Schema(complex, source_schema.nullable)
            return None
        if method_name == 'stdev':
            if source_schema.kind in (bool, int, float):
                return Schema(float, True)
            return None
        return None

    if accessor_name == 'math':
        if method_name in ('fsum', 'hypot'):
            return Schema(float, False)
        if method_name in ('gcd', 'lcm'):
            return Schema(int, False)
        if method_name == 'prod' and source_schema is not None:
            result_kind = (
                int if source_schema.kind is bool else source_schema.kind
            )
            if result_kind in (int, float, complex):
                return Schema(result_kind, False)
        return None

    if accessor_name == 'stats':
        if source_schema is None:
            return None
        if method_name in ('mean', 'fmean', 'geometric_mean', 'harmonic_mean'):
            if source_schema.kind in (bool, int, float):
                return Schema(float, source_schema.nullable)
            return None
        if method_name in ('median_low', 'median_high', 'mode'):
            return Schema(source_schema.kind, source_schema.nullable)
        if method_name in ('variance', 'stdev'):
            if source_schema.kind in (bool, int, float):
                return Schema(float, True)
            return None
        if method_name in ('pvariance', 'pstdev'):
            if source_schema.kind in (bool, int, float):
                return Schema(float, source_schema.nullable)
        return None

    return None


def _invoke_bound_reduction(vector, method_name, accessor_name):
    target = (
        vector
        if accessor_name is None
        else getattr(vector, accessor_name)
    )
    return getattr(target, method_name)()


def _verdict_identity(method_name, accessor_name):
    """The empty-fold identity for bound all()/any(); None for others."""
    if accessor_name is not None:
        return None
    return VERDICT_IDENTITY.get(method_name)


def _warn_empty_verdict_groups(
    empty_keys,
    total_groups,
    aggregation_name,
    description,
    method_name,
    function_name,
):
    """One warning per aggregation output naming the no-known-value groups."""
    identity = VERDICT_IDENTITY[method_name]
    if empty_keys == [()]:
        where = "the whole table has no known values (zero rows or all null)"
    else:
        shown = ", ".join(repr(key) for key in empty_keys[:8])
        if len(empty_keys) > 8:
            shown += ", ..."
        where = (
            f"{len(empty_keys)} of {total_groups} groups have no known "
            f"values (keys: {shown})"
        )
    warnings.warn(
        f"{function_name}() aggregation '{aggregation_name}' "
        f"({description}): {where}; {method_name}() returned its identity "
        f"({identity}) there. Qualify via a lambda to silence this warning, "
        f"e.g. lambda g: g.<col>.{method_name}(warn_on_empty=False).",
        SerifEmptyReductionWarning,
        stacklevel=2,
    )


def _pick_schema(source, method, accessor, values):
    """A positional pick keeps its source type, even if every pick is null."""
    if accessor is not None or method not in ("first", "last"):
        return None
    schema = source.schema()
    if schema is None or schema.nullable:
        return schema
    # An empty whole-table group produces one missing scalar.
    if len(source) == 0 and values:
        return Schema(schema.kind, True)
    return schema


def check_length(reduction, nrows):
    """Validate when a reduction is reached, preserving earlier callback effects."""
    length = len(reduction.source)
    if length != nrows:
        raise SerifValueError(
            f"aggregations['{reduction.name}']: vector length "
            f"{length} != table length {nrows}"
        )


def _evaluate_bound(reduction, group_items, function_name, result_schema):
    """Evaluate in group-major order, keeping results and warnings per output."""
    name, _, source, method, accessor = reduction
    if accessor is None and method in {
        "unique", "sort_by", "dropna", "is_na", "copy", "to_object",
        "cast", "fillna", "coalesce", "is_in", "is_type", "alias",
    }:
        raise SerifTypeError(
            f"{function_name}() is flat-only. {method}() returns a vector, not a scalar."
        )

    block = source.ndims() == 2
    if block and function_name == "window":
        raise SerifTypeError(
            f"aggregations['{name}']: block aggregations (t[cols].<method>) "
            "are not supported in window() yet; use a single-column aggregation "
            "or aggregate()."
        )

    columns = tuple(iter_columns(source)) if block else (source,)
    identity = _verdict_identity(method, accessor)
    detail = f"block method '{method}'" if block else f"'{method}'"
    outputs = [[] for _ in columns]
    empty_keys = [[] for _ in columns]
    labels = [col._name if block else None for col in columns]
    slicers = [_make_group_slicer(col) for col in columns]

    for key, rows in group_items:
        for i, slice_group in enumerate(slicers):
            vector = slice_group(rows, labels[i])
            if identity is None:
                value = _invoke_bound_reduction(vector, method, accessor)
            else:
                value = known_verdict(vector, method)
                if value is None:
                    empty_keys[i].append(key)
                    value = identity
            _reject_nonscalar(name, value, detail, function_name)
            outputs[i].append(value)

    # Emit all block warnings before handing any column to the result builder.
    for i, missing in enumerate(empty_keys):
        if missing:
            description = detail
            if block:
                label = labels[i] if labels[i] is not None else f"col{i}"
                description += f", column '{label}'"
            _warn_empty_verdict_groups(
                missing, len(group_items), name, description, method, function_name,
            )

    for i, column in enumerate(columns):
        values = outputs[i]
        schema = result_schema or _pick_schema(column, method, accessor, values)
        if schema is None and identity is not None and values:
            schema = Schema(bool, False)
        if schema is None and not group_items:
            schema = _known_reduction_schema(column, method, accessor)
        output_name = _block_name(name, labels[i], i) if block else name
        yield output_name, values, schema


def apply_aggregations(table, reductions, group_items, nrows, *, function_name):
    """Evaluate requests in order, including constants and arbitrary callbacks."""
    Table = _table_class()
    for reduction in reductions:
        name, function = reduction.name, reduction.function
        schema = getattr(function, '_serif_result_schema', None)
        if schema is None and not group_items and function is len:
            schema = Schema(int, False)
        group_results = getattr(function, '_serif_group_results', None)
        if group_results is not None:
            yield name, group_results(group_items), schema
        elif reduction.source is not None:
            check_length(reduction, nrows)
            yield from _evaluate_bound(reduction, group_items, function_name, schema)
        elif callable(function):
            slicers = [(column, _make_group_slicer(column)) for column in iter_columns(table)]
            output = []
            for _, rows in group_items:
                columns = [slice_group(rows, col._name) for col, slice_group in slicers]
                value = function(Table(columns))
                _reject_nonscalar(name, value, "callable", function_name)
                output.append(value)
            yield name, output, schema
        else:
            raise SerifTypeError(
                f"Table.{function_name}() expected a bound Vector method or callable "
                f"for aggregations['{name}'].\n"
                f"Received {type(function).__name__}.\n"
                "Pass the method itself, for example t.col.sum without parentheses."
            )


def result_column(name, values, schema):
    if schema is None:
        return Vector(values, name=name)
    return Vector._from_iterable_known_dtype(values, schema, name=name)
