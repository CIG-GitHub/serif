"""Shared Table partitioning and grouped aggregation evaluation."""

import warnings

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


def plan_keys(table, groupby, aggregations, *, allow_blocks):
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
    for name, function in aggregations.items():
        bound = _bound_reduction(function)
        if allow_blocks and bound is not None and bound[0].ndims() == 2:
            for index, column in enumerate(bound[0]._schema_columns()):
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
    return keys, names


def _bucket_storages(storages, nrows, *, track_row_keys=False):
    """Bucket validated key storage through optional, then Python paths."""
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


def build_partition_index(
    table,
    groupby,
    *,
    track_row_keys=False,
    key_label="groupby key",
):
    """Bucket resolved group keys in first-appearance order."""
    nrows = len(table)
    for index, column in enumerate(groupby):
        if len(column) != nrows:
            raise SerifValueError(
                f"{key_label} at index {index} has length {len(column)}, "
                f"but table has {nrows} rows."
            )

    partition_index, row_keys = _bucket_storages(
        [column._storage for column in groupby],
        nrows,
        track_row_keys=track_row_keys,
    )
    return groupby, partition_index, row_keys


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


def _bound_reduction(function):
    """Return (source, method, accessor) for a Serif-bound operation."""
    owner = getattr(function, '__self__', None)
    if isinstance(owner, Vector):
        return owner, function.__name__, None

    source = getattr(owner, '_serif_bound_vector', None)
    accessor_name = getattr(owner, '_serif_accessor_name', None)
    if isinstance(source, Vector) and accessor_name is not None:
        return source, function.__name__, accessor_name
    return None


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


def apply_aggregations(
    table,
    aggregations,
    group_items,
    nrows,
    *,
    allow_blocks,
    function_name,
    infer_empty_schema=False,
):
    """Yield each output's name, scalar-result sequence, and known schema."""
    Table = _table_class()
    infer_result_schema = infer_empty_schema and not group_items

    for aggregation_name, function in aggregations.items():
        result_schema = getattr(function, '_serif_result_schema', None)
        if result_schema is None and infer_result_schema and function is len:
            result_schema = Schema(int, False)
        group_results = getattr(function, '_serif_group_results', None)
        if group_results is not None:
            yield aggregation_name, group_results(group_items), result_schema
            continue

        bound_reduction = _bound_reduction(function)
        if bound_reduction is not None:
            source, method_name, accessor_name = bound_reduction
            if len(source) != nrows:
                raise SerifValueError(
                    f"aggregations['{aggregation_name}']: vector length "
                    f"{len(source)} != table length {nrows}"
                )

            # A known transform violates the scalar contract even when
            # no groups exist to run the usual result check.
            if accessor_name is None and method_name in {
                "unique", "sort_by", "dropna", "is_na", "copy", "to_object",
                "cast", "fillna", "coalesce", "is_in", "is_type", "alias",
            }:
                raise SerifTypeError(
                    f"{function_name}() is flat-only. {method_name}() "
                    "returns a vector, not a scalar."
                )
            if source.ndims() == 2:
                if not allow_blocks:
                    raise SerifTypeError(
                        f"aggregations['{aggregation_name}']: block "
                        "aggregations (t[cols].<method>) are not supported "
                        "in window() yet; use a single-column aggregation "
                        "or aggregate()."
                    )

                source_columns = tuple(iter_columns(source))
                source_names = [column._name for column in source_columns]
                width = len(source_columns)
                slicers = [
                    _make_group_slicer(column) for column in source_columns
                ]
                fanned = [[] for _ in range(width)]
                identity = _verdict_identity(method_name, accessor_name)
                empty_by_column = [[] for _ in range(width)]
                total_groups = 0

                for key, row_indices in group_items:
                    total_groups += 1
                    for index in range(width):
                        column_slice = slicers[index](
                            row_indices,
                            source_names[index],
                        )
                        if identity is not None:
                            value = known_verdict(column_slice, method_name)
                            if value is None:
                                empty_by_column[index].append(key)
                                value = identity
                        else:
                            value = _invoke_bound_reduction(
                                column_slice,
                                method_name,
                                accessor_name,
                            )
                        _reject_nonscalar(
                            aggregation_name,
                            value,
                            f"block method '{method_name}'",
                            function_name,
                        )
                        fanned[index].append(value)

                for index in range(width):
                    if empty_by_column[index]:
                        column_description = (
                            source_names[index]
                            if source_names[index] is not None
                            else f"col{index}"
                        )
                        _warn_empty_verdict_groups(
                            empty_by_column[index],
                            total_groups,
                            aggregation_name,
                            f"block method '{method_name}', column "
                            f"'{column_description}'",
                            method_name,
                            function_name,
                        )

                for index in range(width):
                    output_schema = result_schema or _pick_schema(
                        source_columns[index], method_name, accessor_name, fanned[index]
                    )
                    if (
                        output_schema is None
                        and identity is not None
                        and fanned[index]
                    ):
                        output_schema = Schema(bool, False)
                    if output_schema is None and infer_result_schema:
                        output_schema = _known_reduction_schema(
                            source_columns[index],
                            method_name,
                            accessor_name,
                        )
                    yield (
                        _block_name(aggregation_name, source_names[index], index),
                        fanned[index],
                        output_schema,
                    )
            else:
                slicer = _make_group_slicer(source)
                identity = _verdict_identity(method_name, accessor_name)
                empty_keys = []
                total_groups = 0
                output = []
                for key, row_indices in group_items:
                    total_groups += 1
                    group_vector = slicer(row_indices, None)
                    if identity is not None:
                        value = known_verdict(group_vector, method_name)
                        if value is None:
                            empty_keys.append(key)
                            value = identity
                    else:
                        value = _invoke_bound_reduction(
                            group_vector,
                            method_name,
                            accessor_name,
                        )
                    _reject_nonscalar(
                        aggregation_name,
                        value,
                        f"'{method_name}'",
                        function_name,
                    )
                    output.append(value)
                if empty_keys:
                    _warn_empty_verdict_groups(
                        empty_keys,
                        total_groups,
                        aggregation_name,
                        f"'{method_name}'",
                        method_name,
                        function_name,
                    )
                output_schema = result_schema or _pick_schema(
                    source, method_name, accessor_name, output
                )
                if output_schema is None and identity is not None and output:
                    output_schema = Schema(bool, False)
                if output_schema is None and infer_result_schema:
                    output_schema = _known_reduction_schema(
                        source,
                        method_name,
                        accessor_name,
                    )
                yield aggregation_name, output, output_schema
        elif callable(function):
            slicers = [
                (column, _make_group_slicer(column))
                for column in iter_columns(table)
            ]
            output = []
            for key, row_indices in group_items:
                group_columns = [
                    slicer(row_indices, column._name)
                    for column, slicer in slicers
                ]
                value = function(Table(group_columns))
                _reject_nonscalar(
                    aggregation_name,
                    value,
                    "callable",
                    function_name,
                )
                output.append(value)
            yield aggregation_name, output, result_schema
        else:
            hint = (
                f" (got {type(function).__name__} {function!r}; did you call "
                "it by mistake? Use t.col.sum not t.col.sum())"
            )
            raise SerifTypeError(
                f"aggregations['{aggregation_name}'] must be a bound Vector "
                f"method or callable{hint}"
            )
