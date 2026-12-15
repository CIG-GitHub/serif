"""Canonical pure-Python physical implementations for Vector reductions."""

import builtins as _builtins
import math

from ..storage import ArrayStorage


def max_(storage):
    values = [value for value in storage if value is not None]
    return _builtins.max(values) if values else None


def min_(storage):
    values = [value for value in storage if value is not None]
    return _builtins.min(values) if values else None


def first(storage):
    return storage[0] if len(storage) else None


def last(storage):
    n = len(storage)
    return storage[n - 1] if n else None


def _known_values(storage):
    # Let Python's reducers consume the native array directly when every
    # lane is valid. Masked arrays contain placeholders for missing values.
    if isinstance(storage, ArrayStorage) and storage._mask is None:
        return storage._data
    return (value for value in storage if value is not None)


def sum_(storage, kind):
    if kind is float:
        try:
            return fsum(storage)
        except (OverflowError, ValueError):
            # Ordinary sum preserves the existing non-finite fallback.
            pass
    return _builtins.sum(_known_values(storage))


def fsum(storage):
    """Return math.fsum over the known values, including its strict errors."""
    return math.fsum(_known_values(storage))


def prod(storage, kind):
    """Return the multiplicative fold over known values."""
    values = (value for value in storage if value is not None)
    if kind is float:
        # Match sum_'s typed identity for an empty fixed-width float vector.
        return math.prod(values, start=1.0)
    return math.prod(values)


def gcd(storage):
    result = 0
    for value in storage:
        if value is not None:
            result = math.gcd(result, value)
    return result


def lcm(storage):
    result = 1
    for value in storage:
        if value is not None:
            result = math.lcm(result, value)
    return result


def hypot(storage):
    return math.hypot(*(value for value in storage if value is not None))


def dist(left_storage, right_storage):
    left = []
    right = []
    for left_value, right_value in zip(
        left_storage,
        right_storage,
        strict=True,
    ):
        if left_value is None or right_value is None:
            continue
        left.append(left_value)
        right.append(right_value)
    return math.dist(left, right)


def all_(storage):
    """AND over the known values; None means there were no known values."""
    seen_known = False
    for value in storage:
        if value is None:
            continue
        if not value:
            return False
        seen_known = True
    return True if seen_known else None


def any_(storage):
    """OR over the known values; None means there were no known values."""
    seen_known = False
    for value in storage:
        if value is None:
            continue
        if value:
            return True
        seen_known = True
    return False if seen_known else None


def mean(storage):
    values = [value for value in storage if value is not None]
    return _builtins.sum(values) / len(values) if values else None


def stdev(storage, population=False):
    values = [value for value in storage if value is not None]
    if len(values) < 2:
        return None
    mean_value = _builtins.sum(values) / len(values)
    numerator = _builtins.sum(
        (value - mean_value) * (value - mean_value)
        for value in values
    )
    return (numerator / (len(values) - 1 + population)) ** 0.5


def count(storage):
    return _builtins.sum(1 for value in storage if value is not None)
