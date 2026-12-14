"""Vector reduction semantics.

Reductions consume the innermost dimension. Rank-2 values lift the same
reduction over their columns; rank-1 values reduce their scalar storage.
"""

import warnings
from collections.abc import Iterable
from itertools import repeat

from .._execution import DECLINED
from ..errors import SerifEmptyReductionWarning
from ..errors import SerifTypeError
from ..errors import SerifValueError
from . import dispatch as _dispatch
from .dtype import Schema
from .dtype import infer_kind
from .dtype import validate_scalar
from ._python import reductions as _python_reductions
from .storage import _TemporalStorage


class _ConstantReduction:
    """A schema-known reduction that returns one fixed value per group."""

    __slots__ = ('value', '_serif_result_schema')

    def __init__(self, value, schema):
        self.value = value
        self._serif_result_schema = schema

    def _serif_group_results(self, group_items):
        return repeat(self.value, len(group_items))

    def __call__(self, _group):
        return self.value


def constant(vector, value, *, dtype=None, nullable=None):
    """Return a reduction that emits ``value`` once for every group."""
    if nullable is not None and nullable is not True and nullable is not False:
        raise SerifTypeError(
            "constant(): nullable must be True, False, or None; "
            f"got {nullable!r}"
        )

    if isinstance(dtype, Schema):
        schema = Schema(
            dtype.kind,
            dtype.nullable if nullable is None else nullable,
        )
    else:
        kind = dtype
        if kind is None:
            kind = infer_kind(value) or object
        schema = Schema(
            kind,
            value is None if nullable is None else nullable,
        )

    value = validate_scalar(value, schema)
    return _ConstantReduction(value, schema)


def _check_warn_on_empty(method_name, warn_on_empty):
    # Identity checks, not truthiness: warn_on_empty=0 is a bug, not a False.
    if warn_on_empty is True or warn_on_empty is False:
        return
    raise SerifTypeError(
        f"{method_name}(): warn_on_empty must be True or False; "
        f"got {warn_on_empty!r}"
    )


def _extreme(storage, name):
    """max_/min_ through the accelerators, then Python. A native date or
    datetime column reduces its int ticks and boxes only the one result."""
    temporal = storage if isinstance(storage, _TemporalStorage) else None
    if temporal is not None:
        storage = temporal.tick_view()
    result = _dispatch.reduction(name, storage)
    if result is DECLINED:
        result = getattr(_python_reductions, name)(storage)
    if temporal is not None and result is not None:
        result = temporal._box(result)
    return result


def max(vector):
    if vector.ndims() == 2:
        return vector.copy((c.max() for c in vector.cols()), name=None)
    return _extreme(vector._storage, 'max_')


def min(vector):
    if vector.ndims() == 2:
        return vector.copy((c.min() for c in vector.cols()), name=None)
    return _extreme(vector._storage, 'min_')


def first(vector):
    if vector.ndims() == 2:
        return vector.copy((c.first() for c in vector.cols()), name=None)
    return _python_reductions.first(vector._storage)


def last(vector):
    if vector.ndims() == 2:
        return vector.copy((c.last() for c in vector.cols()), name=None)
    return _python_reductions.last(vector._storage)


def sum(vector):
    if vector.ndims() == 2:
        return vector.copy((c.sum() for c in vector.cols()), name=None)
    fast = _dispatch.reduction('sum_', vector._storage)
    if fast is not DECLINED:
        return fast
    schema = vector.schema()
    return _python_reductions.sum_(
        vector._storage,
        schema.kind if schema is not None else object,
    )


def fsum(vector):
    return _python_reductions.fsum(vector._storage)


def prod(vector):
    fast = _dispatch.reduction('prod', vector._storage)
    if fast is not DECLINED:
        return fast
    schema = vector.schema()
    return _python_reductions.prod(
        vector._storage,
        schema.kind if schema is not None else object,
    )


def gcd(vector):
    fast = _dispatch.reduction('gcd', vector._storage)
    if fast is not DECLINED:
        return fast
    return _python_reductions.gcd(vector._storage)


def lcm(vector):
    fast = _dispatch.reduction('lcm', vector._storage)
    if fast is not DECLINED:
        return fast
    return _python_reductions.lcm(vector._storage)


def hypot(vector):
    return _python_reductions.hypot(vector._storage)


def _vector_class():
    from ..vector import Vector
    return Vector


def _dist_values(vector, other):
    Vector = _vector_class()
    if isinstance(other, Vector):
        if other.ndims() != 1:
            raise SerifTypeError(
                "dist() cannot compare a Vector with a Table"
            )
        values = other._storage
    elif isinstance(other, Iterable) and not isinstance(
        other,
        (str, bytes, bytearray),
    ):
        values = tuple(other)
    else:
        raise SerifTypeError(
            "dist() requires another Vector or numeric iterable"
        )

    if len(vector) != len(values):
        raise SerifValueError(
            f"Length mismatch: {len(vector)} != {len(values)}"
        )
    return values


def dist(vector, other):
    right_values = _dist_values(vector, other)
    return _python_reductions.dist(vector._storage, right_values)


# all()/any() skip nulls like every other reduction. With no known values
# they return Python's identity for the empty fold.
VERDICT_IDENTITY = {'all': True, 'any': False}


def known_verdict(vector, method_name):
    """Fold a rank-1 vector's known values; None if there were none.

    Shared by Vector.all()/any() and grouped aggregation, which reports
    groups with no known values in one warning of its own.
    """
    fold = (
        _python_reductions.all_
        if method_name == 'all'
        else _python_reductions.any_
    )
    return fold(vector._storage)


def _verdict(vector, method_name, warn_on_empty):
    _check_warn_on_empty(method_name, warn_on_empty)
    if vector.ndims() == 2:
        return _vector_class()._from_iterable_known_kind(
            (
                getattr(column, method_name)(warn_on_empty=warn_on_empty)
                for column in vector.cols()
            ),
            bool,
            name=None,
        )
    verdict = known_verdict(vector, method_name)
    if verdict is not None:
        return verdict
    identity = VERDICT_IDENTITY[method_name]
    if warn_on_empty:
        n = len(vector._storage)
        input_description = (
            "an empty vector" if n == 0 else f"{n} values, all null"
        )
        warnings.warn(
            f"{method_name}() found no known values ({input_description}): "
            f"returning {identity}, the identity, as Python's "
            f"{method_name}([]) does. Pass warn_on_empty=False to silence "
            f"this warning.",
            SerifEmptyReductionWarning,
            stacklevel=4,
        )
    return identity


def all(vector, warn_on_empty=True):
    return _verdict(vector, 'all', warn_on_empty)


def any(vector, warn_on_empty=True):
    return _verdict(vector, 'any', warn_on_empty)


def mean(vector):
    if vector.ndims() == 2:
        return vector.copy((c.mean() for c in vector.cols()), name=None)
    fast = _dispatch.reduction('mean', vector._storage)
    if fast is not DECLINED:
        return fast
    return _python_reductions.mean(vector._storage)


def stdev(vector, population=False):
    if vector.ndims() == 2:
        return vector.copy(
            (c.stdev(population) for c in vector.cols()),
            name=None,
        )
    fast = _dispatch.reduction(
        'stdev',
        vector._storage,
        population=population,
    )
    if fast is not DECLINED:
        return fast
    return _python_reductions.stdev(
        vector._storage,
        population=population,
    )


def count(vector):
    if vector.ndims() == 2:
        return vector.copy((c.count() for c in vector.cols()), name=None)
    return _python_reductions.count(vector._storage)
