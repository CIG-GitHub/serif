"""Shared public argument checks before indexing, mutation or dispatch."""

from .errors import SerifTypeError
from .errors import SerifValueError


def type_mismatch(name, expected, value, *, operation=None):
    """Describe an argument mismatch without inspecting or rendering its data."""
    prefix = f"{operation} " if operation else ""
    return f"{prefix}{name} must be {expected}, got {type(value).__name__}"


def require_bool(value, name, *, operation=None):
    if type(value) is not bool:
        raise SerifTypeError(type_mismatch(name, "bool", value, operation=operation))
    return value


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
