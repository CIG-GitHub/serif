"""Vector pointwise operator semantics."""

import operator
from collections.abc import Iterable

from .._execution import DECLINED
from ..errors import SerifTypeError
from ..errors import SerifValueError
from . import dispatch as _dispatch
from . import temporal as _temporal
from ._python import operators as _python_ops
from .dtype import Schema
from .dtype import infer_dtype
from .dtype import promote_kinds
from .storage import BoolStorage


def _vector_class():
    # Local import avoids a cycle while the concrete Vector delegates here.
    from ..vector import Vector
    return Vector


def _reverse_add(y, x):
    return x + y


def _reverse_sub(y, x):
    return x - y


def _reverse_truediv(y, x):
    return x / y


def _reverse_floordiv(y, x):
    return x // y


def _reverse_mod(y, x):
    return x % y


def _reverse_pow(y, x):
    return x ** y


# Kleene three-valued logic (see docs/null-semantics.md). The known operand
# may settle the result; otherwise unknown propagates.
def _kleene_and(x, y):
    if x is not None and not x:
        return False
    if y is not None and not y:
        return False
    if x is None or y is None:
        return None
    return True


def _kleene_or(x, y):
    if x is not None and x:
        return True
    if y is not None and y:
        return True
    if x is None or y is None:
        return None
    return False


def _kleene_xor(x, y):
    # No settling operand for xor: unknown with anything is unknown.
    if x is None or y is None:
        return None
    return bool(x) != bool(y)


_KLEENE_OP_NAMES = {
    _kleene_and: 'and',
    _kleene_or: 'or',
    _kleene_xor: 'xor',
}

_FORWARD_DIVISION_OPS = (
    operator.truediv,
    operator.floordiv,
    operator.mod,
)


def _pre_compute_op_schema(lhs_schema, rhs, op_func=None):
    """Resolve a binary operation's output Schema without touching data.

    Returns None when the result type cannot be determined from types alone,
    including object dtype, temporal operations, and unknown right-hand kinds.
    """
    if lhs_schema is None or lhs_schema.kind is object:
        return None
    lhs_kind = lhs_schema.kind
    if op_func in (operator.pow, _reverse_pow):
        # Infer value-dependent exponents. Keep known schemas even with
        # no executing lanes when a scalar integer determines the result.
        if op_func is operator.pow and type(rhs) in (int, bool):
            if lhs_kind in (bool, int):
                return Schema(float if rhs < 0 else int, lhs_schema.nullable)
            if lhs_kind in (float, complex):
                return lhs_schema
        return None

    is_truediv = op_func is operator.truediv or op_func is _reverse_truediv
    Vector = _vector_class()

    if isinstance(rhs, Vector):
        rhs_schema = rhs._dtype
        if rhs_schema is None or rhs_schema.kind is object:
            return None
        result_kind = promote_kinds(lhs_kind, rhs_schema.kind)
        if result_kind is None:
            return None
        if result_kind is bool:
            result_kind = int
        if is_truediv and result_kind is int:
            result_kind = float
        return Schema(
            result_kind,
            lhs_schema.nullable or rhs_schema.nullable,
        )

    rhs_kind = type(rhs)
    result_kind = promote_kinds(lhs_kind, rhs_kind)
    if result_kind is None:
        return None
    if result_kind is bool:
        result_kind = int
    if is_truediv and result_kind is int:
        result_kind = float
    return Schema(result_kind, lhs_schema.nullable)


def _wrap_storage(storage, schema):
    """Wrap backend storage with the same metadata as the pure constructor."""
    Vector = _vector_class()
    return Vector._from_storage(storage, schema)


def _validate_forward_division(left, right, op_func):
    """Raise Python's division error before the pure path runs.

    Every optional backend declines when a valid lane has a zero divisor,
    so this lane-by-lane scan only runs once they have all declined.
    """
    if op_func not in _FORWARD_DIVISION_OPS:
        return
    Vector = _vector_class()
    if isinstance(right, Vector):
        pairs = zip(left, right, strict=True)
        for left_value, right_value in pairs:
            if (
                left_value is not None
                and right_value is not None
                and right_value == 0
            ):
                op_func(left_value, right_value)
        return
    if right is None or right != 0:
        return
    for left_value in left:
        if left_value is not None:
            op_func(left_value, right)


def null_literal_compare(op):
    """Reject scalar None equality; missingness must be tested explicitly."""
    symbol = '!=' if op is operator.ne else '=='
    alternative = '~v.is_na()' if op is operator.ne else 'v.is_na()'
    raise SerifTypeError(
        f"Cannot compare against scalar None with '{symbol}'. "
        f"Use {alternative} for an explicit missingness test."
    )


def elementwise_compare(vector, other, op):
    other = vector._check_duplicate(other)
    Vector = _vector_class()

    if isinstance(other, Vector) and other.ndims() > 1:
        return other._lift_comparison_from(vector, op)

    # Element-wise: unknown in, unknown out (docs/null-semantics.md).
    if isinstance(other, Vector):
        if len(vector) != len(other):
            raise SerifValueError(
                f"Length mismatch: {len(vector)} != {len(other)}"
            )
        other_schema = other.schema()
        nullable = (
            (vector._dtype.nullable if vector._dtype is not None else True)
            or (other_schema.nullable if other_schema is not None else True)
        )
        # Native date/datetime columns of one kind compare as int ticks.
        ticks = _temporal.tick_pair(vector._storage, other._storage)
        if ticks is not None:
            left, right = ticks
        else:
            left, right = vector._storage, other._storage
        fast = _dispatch.compare(left, right, op)
        if fast is not DECLINED:
            return _wrap_storage(fast, Schema(bool, nullable))
        if ticks is None:
            left, right = vector, other
        return _wrap_storage(
            _python_ops.compare_vector(left, right, op),
            Schema(bool, nullable),
        )

    if isinstance(other, Iterable) and not isinstance(
        other,
        (str, bytes, bytearray),
    ):
        if len(vector) != len(other):
            raise SerifValueError(
                f"Length mismatch: {len(vector)} != {len(other)}"
            )
        storage = _python_ops.compare_vector(vector, other, op)
        assert isinstance(storage, BoolStorage)
        return _wrap_storage(
            storage,
            Schema(bool, storage._mask is not None),
        )

    if other is None and op in (operator.eq, operator.ne):
        return null_literal_compare(op)
    nullable = (
        (vector._dtype.nullable if vector._dtype is not None else True)
        or other is None
    )
    # A native date/datetime column and a matching scalar compare as ticks.
    storage, rhs = vector._storage, other
    ticks = _temporal.tick_scalar(storage, other)
    if ticks is not None:
        storage, rhs = ticks
    fast = _dispatch.compare(storage, rhs, op)
    if fast is not DECLINED:
        return _wrap_storage(fast, Schema(bool, nullable))
    return _wrap_storage(
        _python_ops.compare_scalar(storage, rhs, op),
        Schema(bool, nullable),
    )


def eq(vector, other):
    return vector._elementwise_compare(other, operator.eq)


def ge(vector, other):
    return vector._elementwise_compare(other, operator.ge)


def gt(vector, other):
    return vector._elementwise_compare(other, operator.gt)


def le(vector, other):
    return vector._elementwise_compare(other, operator.le)


def lt(vector, other):
    return vector._elementwise_compare(other, operator.lt)


def ne(vector, other):
    return vector._elementwise_compare(other, operator.ne)


def logical_elementwise(vector, other, kleene_func):
    """Apply a Kleene three-valued logical operation."""
    other = vector._check_duplicate(other)
    Vector = _vector_class()

    if isinstance(other, Vector) and other.ndims() > 1:
        return other._lift_logical_from(vector, kleene_func)

    op_name = _KLEENE_OP_NAMES.get(kleene_func)
    if isinstance(other, Iterable) and not isinstance(
        other,
        (str, bytes, bytearray),
    ):
        if len(vector) != len(other):
            raise SerifValueError(
                f"Length mismatch: {len(vector)} != {len(other)}"
            )
        if op_name is not None and isinstance(other, Vector):
            fast = _dispatch.logical(
                vector._storage,
                other._storage,
                op_name,
            )
            if fast is not DECLINED:
                return _wrap_storage(
                    fast,
                    Schema(bool, fast._mask is not None),
                )
        storage = _python_ops.logical_vector(vector, other, kleene_func)
    else:
        if op_name is not None and (other is None or type(other) is bool):
            fast = _dispatch.logical(vector._storage, other, op_name)
            if fast is not DECLINED:
                return _wrap_storage(
                    fast,
                    Schema(bool, fast._mask is not None),
                )
        storage = _python_ops.logical_scalar(
            vector._storage,
            other,
            kleene_func,
        )
    assert isinstance(storage, BoolStorage)
    return _wrap_storage(
        storage,
        Schema(bool, storage._mask is not None),
    )


def bitwise_kind_error(vector, op_symbol):
    kind = vector._dtype.kind if vector._dtype is not None else None
    kind_name = kind.__name__ if kind is not None else 'object'
    return SerifTypeError(
        f"Unsupported operand type(s) for '{op_symbol}': "
        f"Vector<{kind_name}>. '{op_symbol}' is Kleene-logical on bool "
        f"vectors and bitwise on int vectors; other dtypes raise, as in "
        f"plain Python."
    )


def bit_and(vector, other):
    kind = vector._dtype.kind if vector._dtype is not None else None
    if kind is int:
        return elementwise_operation(
            vector,
            other,
            operator.and_,
            '&',
        )
    if kind is bool:
        return logical_elementwise(vector, other, _kleene_and)
    raise bitwise_kind_error(vector, '&')


def bit_or(vector, other):
    kind = vector._dtype.kind if vector._dtype is not None else None
    if kind is int:
        return elementwise_operation(
            vector,
            other,
            operator.or_,
            '|',
        )
    if kind is bool:
        return logical_elementwise(vector, other, _kleene_or)
    raise bitwise_kind_error(vector, '|')


def bit_xor(vector, other):
    kind = vector._dtype.kind if vector._dtype is not None else None
    if kind is int:
        return elementwise_operation(
            vector,
            other,
            operator.xor,
            '^',
        )
    if kind is bool:
        return logical_elementwise(vector, other, _kleene_xor)
    raise bitwise_kind_error(vector, '^')


def elementwise_operation(vector, other, op_func, op_symbol):
    """Apply a binary operation with Serif's scalar broadcast rules."""
    other = vector._check_duplicate(other)
    Vector = _vector_class()

    if isinstance(other, Vector) and other.ndims() > 1:
        return other._lift_operation_from(
            vector,
            op_func,
            op_symbol,
        )

    if isinstance(other, Vector):
        if len(vector) != len(other):
            raise SerifValueError(
                f"Length mismatch: {len(vector)} != {len(other)}"
            )
        result_dtype = _pre_compute_op_schema(vector._dtype, other, op_func)
        if result_dtype is not None:
            fast = _dispatch.binary(
                vector._storage,
                other._storage,
                op_func,
                result_dtype.kind,
            )
            if fast is not DECLINED:
                return _wrap_storage(fast, result_dtype)
            _validate_forward_division(vector, other, op_func)
        try:
            result = _python_ops.binary_vector(
                vector,
                other,
                op_func,
                result_dtype.kind if result_dtype is not None else None,
            )
        except TypeError as error:
            if (
                result_dtype is not None
                and not isinstance(error, _python_ops._BinaryOperationTypeError)
            ):
                raise
            lhs = (
                vector._dtype.kind.__name__
                if vector._dtype is not None
                else 'object'
            )
            rhs_schema = other.schema()
            rhs = (
                rhs_schema.kind.__name__
                if rhs_schema is not None
                else 'object'
            )
            raise SerifTypeError(
                f"Unsupported operand type(s) for '{op_symbol}': "
                f"Vector<{lhs}> and Vector<{rhs}>."
            )
        if result_dtype is None:
            result_dtype = infer_dtype(result)
            return Vector(result, dtype=result_dtype, name=None)
        return _wrap_storage(result, result_dtype)

    if isinstance(other, Iterable) and not isinstance(
        other,
        (str, bytes, bytearray),
    ):
        if len(vector) != len(other):
            raise SerifValueError(
                f"Length mismatch: {len(vector)} != {len(other)}"
            )
        try:
            result_values = _python_ops.binary_vector(
                vector,
                other,
                op_func,
            )
        except TypeError:
            lhs = (
                vector._dtype.kind.__name__
                if vector._dtype is not None
                else 'object'
            )
            raise SerifTypeError(
                f"Unsupported operand type(s) for '{op_symbol}': "
                f"Vector<{lhs}> and {type(other).__name__} elements."
            )
        result_dtype = infer_dtype(result_values)
        return Vector(result_values, dtype=result_dtype, name=None)

    result_dtype = _pre_compute_op_schema(vector._dtype, other, op_func)
    if result_dtype is not None:
        fast = _dispatch.binary(
            vector._storage,
            other,
            op_func,
            result_dtype.kind,
        )
        if fast is not DECLINED:
            return _wrap_storage(fast, result_dtype)
        _validate_forward_division(vector, other, op_func)
    try:
        result = _python_ops.binary_scalar(
            vector._storage,
            other,
            op_func,
            result_dtype.kind if result_dtype is not None else None,
        )
        if result_dtype is None:
            result_dtype = infer_dtype(result)
            return Vector(result, dtype=result_dtype, name=None)
        return _wrap_storage(result, result_dtype)
    except TypeError:
        lhs = (
            vector._dtype.kind.__name__
            if vector._dtype is not None
            else 'object'
        )
        raise SerifTypeError(
            f"Unsupported operand type(s) for '{op_symbol}': "
            f"'{lhs}' and '{type(other).__name__}'."
        )


def unary_operation(vector, op_func):
    """Apply a unary operation to every non-null element."""
    schema = vector._dtype
    if schema is not None:
        if schema.kind is bool:
            schema = Schema(int, schema.nullable)
        elif schema.kind is complex and op_func is operator.abs:
            schema = Schema(float, schema.nullable)
    if schema is not vector._dtype:
        return _vector_class()._from_iterable_known_dtype(
            (None if value is None else op_func(value) for value in vector),
            schema, name=vector._name,
        )
    try:
        storage = _python_ops.unary_storage(vector._storage, op_func)
    except OverflowError:
        # Negating the minimum signed int64 needs Python integer storage.
        from .storage import ArrayStorage
        if not isinstance(vector._storage, ArrayStorage) or schema.kind is not int:
            raise
        return _vector_class()._from_iterable_known_dtype(
            (None if value is None else op_func(value) for value in vector),
            schema, name=vector._name,
        )
    return vector._clone(storage)


def add(vector, other):
    return elementwise_operation(vector, other, operator.add, '+')


def mul(vector, other):
    return elementwise_operation(vector, other, operator.mul, '*')


def sub(vector, other):
    return elementwise_operation(vector, other, operator.sub, '-')


def neg(vector):
    return unary_operation(vector, operator.neg)


def pos(vector):
    return unary_operation(vector, operator.pos)


def abs(vector):
    return unary_operation(vector, operator.abs)


def invert(vector):
    # Boolean inversion is Kleene logical NOT: NOT unknown is unknown.
    if vector._dtype and vector._dtype.kind is bool:
        fast = _dispatch.invert(vector._storage)
        if fast is not DECLINED:
            return _wrap_storage(
                fast,
                Schema(bool, vector._dtype.nullable),
            )
        return _wrap_storage(
            _python_ops.invert_bool(vector),
            Schema(bool, vector._dtype.nullable),
        )
    return unary_operation(vector, operator.invert)


def truediv(vector, other):
    return elementwise_operation(
        vector,
        other,
        operator.truediv,
        '/',
    )


def floordiv(vector, other):
    return elementwise_operation(
        vector,
        other,
        operator.floordiv,
        '//',
    )


def mod(vector, other):
    return elementwise_operation(vector, other, operator.mod, '%')


def pow(vector, other):
    return elementwise_operation(vector, other, operator.pow, '**')


def radd(vector, other):
    return elementwise_operation(vector, other, _reverse_add, '+')


def rmul(vector, other):
    return vector.__mul__(other)


def rsub(vector, other):
    return elementwise_operation(vector, other, _reverse_sub, '-')


def rtruediv(vector, other):
    return elementwise_operation(
        vector,
        other,
        _reverse_truediv,
        '/',
    )


def rfloordiv(vector, other):
    return elementwise_operation(
        vector,
        other,
        _reverse_floordiv,
        '//',
    )


def rmod(vector, other):
    return elementwise_operation(vector, other, _reverse_mod, '%')


def rpow(vector, other):
    return elementwise_operation(vector, other, _reverse_pow, '**')


def bit_lshift(vector, other):
    return elementwise_operation(
        vector,
        other,
        operator.lshift,
        '<<',
    )


def bit_rshift(vector, other):
    return elementwise_operation(
        vector,
        other,
        operator.rshift,
        '>>',
    )
