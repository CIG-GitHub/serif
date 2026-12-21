"""Optional accelerator routing for Vector physical operations."""

import operator

from .._execution import DECLINED, first_supported


def compare(storage, rhs, op_func):
    """Try fixed-width comparison, then string comparison."""
    def numpy_compare():
        from ._numpy import operators

        return operators.compare_storage(storage, rhs, op_func)

    def arrow_compare():
        from ._arrow import operators

        return operators.compare_strings(storage, rhs, op_func)

    return first_supported(
        numpy_compare,
        arrow_compare,
    )


def logical(storage, rhs, op_name):
    from ._numpy import operators as numpy_ops

    return numpy_ops.logical_storage(storage, rhs, op_name)


def invert(storage):
    from ._numpy import operators as numpy_ops

    return numpy_ops.invert_storage(storage)


def binary(storage, rhs, op_func, result_kind):
    """Run arithmetic accelerators in their explicit priority order."""
    def rust_integer_binary():
        from ._rust import operators

        return operators.binop_storage(
            storage,
            rhs,
            op_func,
            result_kind,
        )

    def arrow_float_division():
        from ._arrow import operators

        return operators.div_floats(
            storage,
            rhs,
            op_func,
            result_kind,
        )

    def numpy_binary():
        from ._numpy import operators

        return operators.binop_storage(
            storage,
            rhs,
            op_func,
            result_kind,
        )

    def arrow_integer_binary():
        from ._arrow import operators

        return operators.binop_ints(
            storage,
            rhs,
            op_func,
            result_kind,
        )

    attempts = [rust_integer_binary]
    if op_func is operator.truediv:
        attempts.append(arrow_float_division)
    attempts.extend((
        numpy_binary,
        arrow_integer_binary,
    ))
    return first_supported(*attempts)


def unary_math(storage, function_name):
    from ._numpy import math

    return math.unary_storage(storage, function_name)


def binary_math(storage, operand, function_name):
    from ._numpy import math

    return math.binary_storage(storage, operand, function_name)


def reduction(function_name, storage, *args, **kwargs):
    if function_name in ('sum_', 'mean'):
        from ._rust import reductions as rust

        if function_name == 'sum_':
            result = rust.sum_int(storage)
            if result is not DECLINED:
                return result
        result = rust.reduce_float(storage, mean=function_name == 'mean')
        if result is not DECLINED:
            return result

    from ._numpy import reductions

    return getattr(reductions, function_name)(storage, *args, **kwargs)


def statistic(function_name, storage, *args, **kwargs):
    if function_name == 'mean':
        from ._rust import reductions as rust

        result = rust.reduce_float(storage, mean=True)
        if result is not DECLINED:
            return result

    from ._numpy import statistics

    return getattr(statistics, function_name)(storage, *args, **kwargs)


def filter_storage(storage, mask):
    from ._rust import selection as rust

    result = rust.filter_storage(storage, mask)
    if result is not DECLINED:
        return result

    from ._numpy import selection

    return selection.filter_storage(storage, mask)


def take_storage(storage, indices):
    from ._numpy import selection

    return selection.take_storage(storage, indices)


def take_pad_storage(storage, indices):
    from ._rust import selection as rust

    result = rust.take_pad_storage(storage, indices)
    if result is not DECLINED:
        return result

    from ._numpy import selection

    return selection.take_pad_storage(storage, indices)


def sort_indices(storages, reverse_flags, na_last):
    """Return a stable multi-key row order, or DECLINED."""
    def rust_sort():
        from ._rust import sort

        return sort.sort_indices(storages, reverse_flags, na_last)

    return first_supported(rust_sort)


def popcount(storage):
    from ._numpy import selection

    return selection.popcount_storage(storage)


def null_bytes(mask, n):
    from ._numpy import storage

    return storage.null_bytes(mask, n)


def fill_nulls(storage, fill):
    from ._numpy import transforms

    return transforms.fill_nulls(storage, fill)


def is_in(storage, members, match_null):
    """Try numeric membership in numpy, then string membership in Arrow."""
    def numpy_is_in():
        from ._numpy import transforms

        return transforms.is_in(storage, members, match_null)

    def arrow_is_in():
        from ._arrow import transforms

        return transforms.is_in_strings(storage, members, match_null)

    return first_supported(numpy_is_in, arrow_is_in)
