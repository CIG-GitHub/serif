"""
Type inference and scalar validation for Vector / Table.

Schema is a lightweight namedtuple (kind, nullable) returned by Vector.schema().
All promotion, inference, and validation logic lives here as standalone functions.
"""

from __future__ import annotations
from collections import namedtuple
from datetime import date
from datetime import datetime
from typing import Any
from typing import Iterable
from typing import Optional
from typing import Type

from ..errors import SerifTypeError
from ..errors import SerifValueError


Schema = namedtuple('Schema', ['kind', 'nullable'])
Schema.__doc__ = """Describe a Vector type and whether it accepts None.

Parameters
----------
kind : type
    Python type (int, float, str, date, etc.)
nullable : bool
    Whether the column may contain None values
"""


_KIND_PROMOTION = {
    (bool,    bool):    bool,
    (bool,    int):     int,
    (int,     bool):    int,
    (int,     int):     int,
    (int,     float):   float,
    (float,   int):     float,
    (float,   float):   float,
    (int,     complex): complex,
    (float,   complex): complex,
    (complex, int):     complex,
    (complex, float):   complex,
    (complex, complex): complex,
    (str,     str):     str,
}


def promote_kinds(left_kind: Type, right_kind: Type) -> Optional[Type]:
    """Return the statically promoted kind, or None when it is unknown."""
    return _KIND_PROMOTION.get((left_kind, right_kind))


def is_numeric_kind(kind: Type) -> bool:
    """True if kind is bool, int, float, or complex."""
    try:
        return issubclass(kind, (int, float, complex, bool))
    except TypeError:
        return False


def is_temporal_kind(kind: Type) -> bool:
    """True if kind is date or datetime."""
    try:
        return issubclass(kind, (date, datetime))
    except TypeError:
        return False


def promote_dtype(schema: Schema, value: Any) -> Schema:
    """
    Return a new Schema promoted to accommodate value.

    None values update nullable only; the kind is unchanged.
    Mixed incompatible types infer object without warning.
    """
    if value is None:
        if schema.nullable:
            return schema
        return Schema(schema.kind, True)

    vtype = type(value)

    if vtype is schema.kind:
        return schema

    if is_numeric_kind(schema.kind) and isinstance(value, (int, float, complex, bool)):
        if schema.kind is complex or vtype is complex:
            new_kind = complex
        elif schema.kind is float or vtype is float:
            new_kind = float
        elif schema.kind is int or vtype is int:
            new_kind = int
        else:
            new_kind = bool
        if new_kind is not schema.kind:
            return Schema(new_kind, schema.nullable)
        return schema

    if is_temporal_kind(schema.kind) and isinstance(value, (date, datetime)):
        if schema.kind is datetime or vtype is datetime:
            new_kind = datetime
        else:
            new_kind = date
        if new_kind is not schema.kind:
            return Schema(new_kind, schema.nullable)
        return schema

    if schema.kind in (str, bytes) and vtype is schema.kind:
        return schema

    if schema.kind is not object:
        return Schema(object, schema.nullable)

    return schema


def infer_kind(value: Any) -> Optional[Type]:
    """Infer Python type for a single scalar. Returns None for None values."""
    from decimal import Decimal
    if value is None:
        return None
    if isinstance(value, bool):
        return bool
    if isinstance(value, int):
        return int
    if isinstance(value, float):
        return float
    if isinstance(value, Decimal):
        return Decimal
    if isinstance(value, complex):
        return complex
    if isinstance(value, str):
        return str
    if isinstance(value, bytes):
        return bytes
    if isinstance(value, datetime):
        return datetime
    if isinstance(value, date):
        return date
    if isinstance(value, list):
        return list
    if isinstance(value, dict):
        return dict
    if isinstance(value, tuple):
        return tuple
    return type(value)


def infer_dtype(values: Iterable[Any]) -> Schema:
    """Infer a Schema (kind + nullable) from an iterable of Python scalars.

    Order-independent: leading Nones only set nullable — the kind comes from
    the first non-None value (then normal promotion). [None, 1, 2] and
    [1, 2, None] both infer int?. All-None (or empty) infers object?.
    """
    schema: Optional[Schema] = None
    saw_none = False

    for v in values:
        if schema is None:
            if v is None:
                saw_none = True
                continue
            schema = Schema(infer_kind(v), saw_none)
        else:
            schema = promote_dtype(schema, v)

    if schema is None:
        return Schema(object, True)

    return schema


def exact_numeric_promotion(value, kind):
    """Convert to float or complex only if the integer survives exactly."""
    # Inference also recognizes integer subclasses such as IntEnum.
    integer = int.__int__(value)
    try:
        converted = kind(value)
    except OverflowError:
        pass
    else:
        # Python compares a float and an int without rounding the int first.
        if converted.real == integer:
            return converted

    # Avoid rendering arbitrary-size integers beyond Python's digit limit.
    bits = integer.bit_length()
    label = str(integer) if bits <= 128 else f"<{bits}-bit int>"
    raise SerifValueError(
        f"Cannot represent integer {label} exactly as {kind.__name__}. "
        f"Use object storage to preserve it or explicitly cast to "
        f"{kind.__name__} if rounding is intended."
    )


def validate_scalar(value: Any, dtype: Schema) -> Any:
    """Validate (and possibly coerce) a scalar before writing into a vector."""
    if value is None:
        if not dtype.nullable:
            raise SerifTypeError(
                f"Cannot store None in non-nullable {dtype.kind.__name__} column"
            )
        return None

    vtype = type(value)

    if vtype is dtype.kind:
        return value

    if vtype is int and dtype.kind in (float, complex):
        return exact_numeric_promotion(value, dtype.kind)
    if dtype.kind is float and vtype is bool:
        return float(value)
    if dtype.kind is int and vtype is bool:
        return int(value)
    if dtype.kind is complex and vtype in (float, bool):
        return complex(value)

    if dtype.kind is datetime and vtype is date:
        return datetime.combine(value, datetime.min.time())

    # Non-primitive kinds accept subclass instances: inference normalizes an
    # OrderedDict to kind dict, so validation must accept OrderedDict values
    # too. Primitive/temporal kinds stay exact-type (a datetime must NOT
    # slip into a date column; bool/int/float have explicit coercions above).
    if dtype.kind not in (bool, int, float, complex, str, bytes, date, datetime):
        try:
            if isinstance(value, dtype.kind):
                return value
        except TypeError:
            pass

    raise SerifTypeError(
        f"Vector storage expected a value compatible with column<{dtype.kind.__name__}>.\n"
        f"Received {vtype.__name__}.\n"
        "Check the column schema before supplying values."
    )
