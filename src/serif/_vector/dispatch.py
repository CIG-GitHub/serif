"""Optional accelerator routing for Vector physical operations."""

import operator

from .._execution import DECLINED


def pack_dense(values, kind):
    from ._rust import construction

    return construction.pack_dense(values, kind)


def compare(storage, rhs, op_func):
    from ._numpy import operators as numpy

    result = numpy.compare_storage(storage, rhs, op_func)
    if result is DECLINED:
        from ._arrow import operators as arrow

        return arrow.compare_strings(storage, rhs, op_func)
    return result


def logical(storage, rhs, op_name):
    from ._numpy import operators as numpy_ops

    return numpy_ops.logical_storage(storage, rhs, op_name)


def invert(storage):
    from ._numpy import operators as numpy_ops

    return numpy_ops.invert_storage(storage)


def binary(storage, rhs, op_func, result_kind):
    """Keep imports lazy. Only true division tries Arrow before NumPy."""
    from ._rust import operators as rust

    args = storage, rhs, op_func, result_kind
    result = rust.binop_storage(*args)
    if result is DECLINED and op_func is operator.truediv:
        from ._arrow import operators as arrow

        result = arrow.div_floats(*args)
    if result is DECLINED:
        from ._numpy import operators as numpy

        result = numpy.binop_storage(*args)
    if result is DECLINED:
        from ._arrow import operators as arrow

        result = arrow.binop_ints(*args)
    return result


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
    from ._rust import sort

    return sort.sort_indices(storages, reverse_flags, na_last)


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
    from ._numpy import transforms as numpy

    result = numpy.is_in(storage, members, match_null)
    if result is DECLINED:
        from ._arrow import transforms as arrow

        return arrow.is_in_strings(storage, members, match_null)
    return result


def string_method(storage, method, args, kwargs):
    """Only specialize exact call forms. Python owns argument validation."""
    from .storage import StringStorage

    if kwargs or not isinstance(storage, StringStorage) or not len(storage):
        return DECLINED
    if method in ('lower', 'upper') and not args and storage._buf.isascii():
        # ASCII case conversion cannot change byte lengths or cross a row
        # boundary. Reuse the immutable offsets and validity information.
        data = storage._buf.lower() if method == 'lower' else storage._buf.upper()
        mask = storage._mask
        if mask is not None and not mask.any_null():
            mask = None
        return StringStorage(data, storage._offsets, mask)
    if (method in ('startswith', 'endswith', 'split')
            and len(args) == 1 and type(args[0]) is str):
        from ._rust import strings

        return strings.literal(storage, method, args[0])
    return DECLINED
