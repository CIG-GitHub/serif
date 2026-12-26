"""Optional accelerator routing for Table physical operations."""

from .._execution import DECLINED
from .._vector.storage import tick_pair


def group_single_key(storage):
    from ._numpy import grouping as numpy

    result = numpy.group_indices(storage)
    if result is DECLINED:
        from ._arrow import grouping as arrow

        return arrow.group_strings(storage)
    return result


def join_composite(left, right, expect_left_unique, expect_right_unique,
                   keep_unmatched_left, keep_unmatched_right):
    """Try the native composite probe before Python builds per-row tuples."""
    from ._rust import joins as rust

    return rust.probe_composite(
        left, right, expect_left_unique, expect_right_unique,
        keep_unmatched_left, keep_unmatched_right,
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

    from ._rust import joins as rust

    result = rust.probe_int64(*arguments)
    if result is DECLINED:
        from ._numpy import joins as numpy

        result = numpy.probe_int64_dense(*arguments)
    if result is DECLINED:
        from ._arrow import joins as arrow

        result = arrow.probe_strings_hash(*arguments)
    if result is DECLINED:
        result = numpy.probe_int64(*arguments)
    if result is DECLINED:
        result = arrow.probe_strings(*arguments)
    if ticks and result is not DECLINED and result[0] != 'ok':
        # Duplicate diagnostics must report the original date or datetime.
        return result[0], (left_storage._box(result[1][0]),), result[2]
    return result


def grouped_numeric(key, sources, *, need_sizes, window=False):
    from ._rust import aggregation

    return aggregation.grouped_numeric(key, sources, need_sizes=need_sizes, window=window)


def grouped_sums(key_source, value_sources):
    from ._arrow import aggregation

    return aggregation.grouped_sums(key_source, value_sources)


def coalesce_join_key(left, right, li, ri):
    from ._rust import joins

    return joins.coalesce(left, right, li, ri)


def first_indices(keys):
    from ._rust import aggregation

    return aggregation.first_indices(keys)
