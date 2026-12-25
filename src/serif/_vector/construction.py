"""Vector construction, dtype inference, and subtype selection."""

from datetime import date

from .._execution import DECLINED
from . import dispatch as _dispatch
from ..errors import SerifTypeError
from ..errors import SerifValueError
from .dtype import Schema
from .dtype import infer_dtype
from .dtype import infer_kind
from .dtype import promote_dtype
from .dtype import validate_scalar
from .mutation import _is_editable
from .storage import private_storage
from .storage import storage_from_dense_materialized
from .storage import storage_from_known_iterable
from .storage import storage_from_repeated
from .storage import storage_has_nulls


def _vector_class():
    # Local import avoids a cycle while Vector delegates construction here.
    from ..vector import Vector
    return Vector


def _collect_and_infer(iterable, dtype_hint):
    """Infer an unspecified dtype or validate a supplied dtype constraint."""
    Vector = _vector_class()
    materialized = type(iterable) in (list, tuple)
    data = iterable if materialized else []
    all_vectors = True
    dtype = dtype_hint
    saw_none = False
    saw_vector = False

    for value in iterable:
        if not materialized:
            data.append(value)
        if isinstance(value, Vector):
            # Columns do not inform a scalar dtype. If the collection later
            # proves mixed, inference is repeated over the collected values.
            saw_vector = True
            continue
        all_vectors = False
        if dtype_hint is not None:
            continue
        if dtype is None:
            if value is None:
                saw_none = True
                continue
            dtype = Schema(infer_kind(value), saw_none)
        else:
            dtype = promote_dtype(dtype, value)

    if saw_vector and not all_vectors and dtype_hint is None:
        dtype = None
        saw_none = False
        for value in data:
            if dtype is None:
                if value is None:
                    saw_none = True
                    continue
                dtype = Schema(infer_kind(value), saw_none)
            else:
                dtype = promote_dtype(dtype, value)

    if dtype_hint is not None and not all_vectors:
        validated = []
        changed = False
        for value in data:
            checked = validate_scalar(value, dtype_hint)
            validated.append(checked)
            changed = changed or checked is not value
        if changed:
            data = type(data)(validated)
        dtype = dtype_hint

    if dtype is None and saw_none:
        dtype = Schema(object, True)

    return data, all_vectors, dtype


def _pick_target_class(dtype):
    """Return the concrete Vector subclass for a Schema."""
    Vector = _vector_class()
    if dtype is None:
        return Vector
    if dtype.kind is str:
        from .string import _String
        return _String
    if dtype.kind is int:
        from .numeric import _Int
        return _Int
    if dtype.kind is float:
        from .numeric import _Float
        return _Float
    if dtype.kind is date:
        from .dates import _Date
        return _Date
    return Vector


def new(cls, initial=(), dtype=None, name=None, **kwargs):
    Vector = _vector_class()

    # Subclasses allocate normally; initialize() handles their state.
    if cls is not Vector:
        return object.__new__(cls)

    if dtype is not None and not isinstance(dtype, Schema):
        dtype_hint = Schema(dtype, False)
    else:
        dtype_hint = dtype

    if dtype_hint is None and type(initial) is list and len(initial) >= 128:
        kind = type(initial[0])
        if kind is int or kind is float:
            storage = _dispatch.pack_dense(initial, kind)
            if storage is not DECLINED:
                return from_storage(cls, storage, Schema(kind, False), name)

    data, is_table, dtype = _collect_and_infer(initial, dtype_hint)

    if is_table and data:
        if len({len(value) for value in data}) == 1:
            from ..table import Table
            return Table(initial=data, dtype=dtype, name=name)
        raise SerifValueError(
            "Passing vectors of different length will not produce a Table."
        )

    target_class = _pick_target_class(dtype)
    instance = object.__new__(target_class)
    instance._dtype = dtype
    instance._name = name
    instance._owner = None
    if (
        dtype_hint is None
        and dtype is not None
        and not dtype.nullable
        and dtype.kind in (bool, int, float)
    ):
        instance._storage = storage_from_dense_materialized(
            data,
            dtype.kind,
        )
    else:
        kind = dtype.kind if dtype is not None else None
        instance._storage = storage_from_known_iterable(data, kind)
    return instance


def initialize(vector, initial=(), dtype=None, name=None, **kwargs):
    # new() fully initializes factory-created instances.
    if '_storage' in vector.__dict__:
        return

    vector._name = name
    vector._owner = None
    if dtype is not None:
        if not isinstance(dtype, Schema):
            dtype = Schema(dtype, False)
        vector._dtype = dtype
    dtype = getattr(vector, '_dtype', None)
    kind = dtype.kind if dtype is not None else None
    vector._storage = storage_from_known_iterable(initial, kind)


def clone(vector, new_storage, dtype=..., name=...):
    instance = object.__new__(type(vector))
    instance._dtype = vector._dtype if dtype is ... else dtype
    instance._name = vector._name if name is ... else name
    instance._owner = None
    instance._storage = new_storage
    return instance


def from_storage(cls, storage, dtype, name=None):
    target_class = _pick_target_class(dtype) if dtype is not None else cls
    instance = object.__new__(target_class)
    instance._dtype = dtype
    instance._name = name
    instance._owner = None
    instance._storage = storage
    return instance


def from_iterable_known_dtype(cls, iterable, dtype, *, name=None):
    target_class = _pick_target_class(dtype)
    instance = object.__new__(target_class)
    instance._dtype = dtype
    instance._name = name
    instance._owner = None
    instance._storage = storage_from_known_iterable(iterable, dtype.kind)
    return instance


def from_iterable_known_kind(cls, iterable, kind, *, name=None):
    """Build storage first, deriving only result nullability from its mask."""
    storage = storage_from_known_iterable(iterable, kind)
    dtype = Schema(kind, storage_has_nulls(storage))
    instance = from_storage(cls, storage, dtype, name=name)
    return instance


def filled(cls, value, length, typesafe=False):
    if isinstance(length, bool) or not isinstance(length, int):
        raise SerifTypeError(
            "Vector.filled() length must be a non-negative integer, "
            f"got {type(length).__name__}"
        )
    if length < 0:
        raise SerifValueError(
            f"Vector.filled() length must be non-negative, got {length}"
        )

    if length > 0:
        dtype = infer_dtype([value])
        if typesafe:
            dtype = Schema(dtype.kind, False)
            value = validate_scalar(value, dtype)
        return from_storage(
            cls,
            storage_from_repeated(value, dtype.kind, length),
            dtype,
        )

    dtype = (
        infer_dtype([value])
        if value is not None
        else Schema(object, False)
    )
    if typesafe:
        dtype = Schema(dtype.kind, False)
    return cls(dtype=dtype)


def copy(vector, new_values=None, name=...):
    use_name = vector._name if name is ... else name
    if vector._dtype is not None:
        if new_values is None:
            # A live batch column may change its buffers after this snapshot.
            storage = vector._storage
            if _is_editable(vector):
                storage = private_storage(storage)
            return vector._clone(storage, name=use_name)
        kind = vector._dtype.kind
        return vector._clone(
            storage_from_known_iterable(new_values, kind),
            name=use_name,
        )

    # With no columns, inference has no evidence of the source rank.
    if new_values is None and not vector._storage and vector.ndims() == 2:
        from ..table import Table
        return Table(name=use_name)

    # A dtype-unknown Vector or Table needs full class dispatch. An explicitly
    # empty replacement is distinct from copying the original storage.
    source = (
        list(new_values)
        if new_values is not None
        else list(vector._storage)
    )
    return _vector_class()(source, dtype=None, name=use_name)
