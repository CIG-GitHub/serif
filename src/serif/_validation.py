"""Shared public argument checks before indexing, mutation or dispatch."""

from .errors import SerifTypeError
from .errors import SerifValueError


def type_mismatch(operation, expected, value, *, index=None, hint=None):
    """Report a rule, the observed input and an optional recovery step."""
    actual = type(value).__name__
    if type(value) is int and value.bit_length() <= 64:
        actual = f"{value} (int)"
    location = "" if index is None else f" at zero-based index {index}"
    message = f"{operation} expected {expected}.\nReceived {actual}{location}."
    return f"{message}\n{hint}" if hint else message


DIRECTION_HINT = "Use True for descending or False for ascending."
MISSING_HINT = "Use True to put missing values last or False to put them first."


def require_bool(value, name, operation, hint):
    if type(value) is not bool:
        raise SerifTypeError(type_mismatch(
            operation, f"{name} to be a boolean", value, hint=hint,
        ))
    return value


def mask_mismatch(operation, size, mask_size):
    return (
        f"{operation} expected one boolean per position.\n"
        f"Received a mask length mismatch (mask length {mask_size}, expected {size}).\n"
        "Build the mask from the object being indexed."
    )


def reject_boolean_position(key):
    """Boolean masks are handled separately from individual positions."""
    if isinstance(key, bool):
        raise SerifTypeError("Boolean scalars cannot be used as positions")
    if isinstance(key, slice) and any(
        isinstance(part, bool) for part in (key.start, key.stop, key.step)
    ):
        raise SerifTypeError("Boolean values cannot be used as slice bounds or steps")


def selector_schema(vector):
    schema = vector.schema()
    if schema is None:
        raise SerifTypeError(
            "Selector requires a dtype. Use a bool mask or int positions."
        )
    return schema


def claim_target(seen, index, axis):
    """Check a normalized destination before writing to any selected value."""
    if index in seen:
        raise SerifValueError(
            f"Repeated {axis} {index}. Select each destination only once per statement."
        )
    seen.add(index)


def require_table_shape(rows, columns):
    """Without any columns the table model cannot retain a positive row count."""
    if rows and not columns:
        raise SerifValueError(
            f"Cannot represent {rows} row(s) with zero columns. "
            "Keep at least one column to preserve the rows."
        )
