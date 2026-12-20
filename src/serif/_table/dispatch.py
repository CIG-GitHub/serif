"""Optional accelerator routing for Table physical operations."""

from .._execution import DECLINED, first_supported
from .._vector.temporal import tick_pair


def group_single_key(storage):
    """Try useful optional single-key bucket implementations in order."""
    def numpy_grouping():
        from ._numpy import grouping

        return grouping.group_indices(storage)

    def arrow_grouping():
        from ._arrow import grouping

        return grouping.group_strings(storage)

    return first_supported(
        numpy_grouping,
        arrow_grouping,
    )


def join_single_key(
    left_storage,
    right_storage,
    expect_left_unique,
    expect_right_unique,
    keep_unmatched_left,
    keep_unmatched_right,
):
    """Try useful single-key join implementations in priority order."""
    ticks = tick_pair(left_storage, right_storage)
    arguments = (
        *(ticks or (left_storage, right_storage)),
        expect_left_unique,
        expect_right_unique,
        keep_unmatched_left,
        keep_unmatched_right,
    )

    def rust_hash():
        from ._rust import joins

        return joins.probe_int64(*arguments)

    def numpy_dense():
        from ._numpy import joins

        return joins.probe_int64_dense(*arguments)

    def arrow_hash():
        from ._arrow import joins

        return joins.probe_strings_hash(*arguments)

    def numpy_sorted():
        from ._numpy import joins

        return joins.probe_int64(*arguments)

    def arrow_sorted():
        from ._arrow import joins

        return joins.probe_strings(*arguments)

    result = first_supported(
        rust_hash,
        numpy_dense,
        arrow_hash,
        numpy_sorted,
        arrow_sorted,
    )
    if ticks and result is not DECLINED and result[0] != 'ok':
        # Duplicate diagnostics must report the original date or datetime.
        return result[0], (left_storage._box(result[1][0]),), result[2]
    return result


def grouped_numeric(key, sources, *, need_sizes):
    from ._rust import aggregation

    return aggregation.grouped_numeric(key, sources, need_sizes=need_sizes)


def grouped_sums(key_source, value_sources):
    from ._arrow import aggregation

    return aggregation.grouped_sums(key_source, value_sources)


def coalesce_join_key(left, right, li, ri):
    from ._rust import joins

    return joins.coalesce(left, right, li, ri)
