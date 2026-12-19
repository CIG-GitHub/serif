"""Table column traversal, lookup, naming, metadata, and composition."""

import warnings
from collections.abc import Iterable
from weakref import ref

from .._validation import claim_target
from .._validation import reject_boolean_position
from .._validation import require_table_shape
from ..errors import SerifIndexError
from ..errors import SerifKeyError
from ..errors import SerifTypeError
from ..errors import SerifValueError
from ..naming import _disambiguate
from ..naming import _is_python_keyword
from ..naming import _reserved_collision
from ..naming import _sanitize_user_name
from ..vector import Vector
from .._vector.mutation import FROZEN
from .._vector.storage import TupleStorage
from .._vector.storage import private_storage


def _table_class():
    # Local import avoids a cycle while Table delegates column operations here.
    from ..table import Table
    return Table


def iter_columns(table):
    """Iterate a table's structural columns, never its public row iterator."""
    return iter(table._storage)


def adopt_columns(table, columns=None):
    """Bind current columns to the Table or its active batch edit."""
    owner = table._batch_edit
    if owner is None:
        # A read-out column must not keep the rest of its former Table alive.
        owner = ref(table)
    if columns is None:
        columns = iter_columns(table)
    for column in columns:
        # A frozen column stays frozen even while its Table holds it.
        if column._owner is not FROZEN:
            # Replacements can share buffers with their caller just as
            # columns at batch entry can share with earlier snapshots.
            if table._batch_edit is not None:
                column._storage = private_storage(column._storage)
            column._owner = owner


def missing_column_error(name, context="Table"):
    return SerifKeyError(f"Column '{name}' not found in {context}")


class AmbiguousColumnError(SerifKeyError):
    """A selector identifies more than one column."""


def _ambiguous(columns, key, positions):
    choices = ", ".join(f"{i}: {columns[i]._name!r}" for i in positions)
    return AmbiguousColumnError(
        f"Column {key!r} is ambiguous ({choices}). "
        f"Use a position such as t.cols({positions[0]}) or rename by index."
    )


def resolve_column_key(columns, key, column_map):
    """Resolve original labels and aliases together, counting each slot once."""
    matches = {i for i, column in enumerate(columns) if column._name == key}
    if isinstance(key, str):
        lowered = key.lower()
        alias = column_map.get(lowered)
        if isinstance(alias, tuple):
            matches.update(alias)
        elif alias is not None:
            matches.add(alias)
        else:
            # Unique columns also accept an explicit indexed spelling.
            # Only canonical spellings participate in bracket lookup, so
            # an unrelated literal label like "x__42" remains selectable.
            prefix, sep, suffix = lowered.rpartition("__")
            if prefix and sep and suffix.isdigit():
                base = _sanitize_user_name(prefix)
                i = column_map.get(base)
                if isinstance(i, int) and _disambiguate(base, i) == lowered:
                    matches.add(i)

    if not matches:
        raise missing_column_error(key)
    if len(matches) > 1:
        raise _ambiguous(columns, key, sorted(matches))
    return matches.pop()


def parse_indexed_attribute(attr):
    """Parse ``name__N`` into its sanitized base name and column index."""
    base, separator, suffix = attr.rpartition('__')
    if separator and suffix.isdigit():
        if not base:
            raise AttributeError(
                f"Invalid indexed accessor '{attr}': missing base name"
            )
        return _sanitize_user_name(base), int(suffix)
    return attr, None


def resolve_indexed_attribute(columns, attr):
    """Resolve and validate an indexed attribute, or return ``None``."""
    base_name, column_index = parse_indexed_attribute(attr)
    if column_index is None:
        return None
    if column_index < 0 or column_index >= len(columns):
        raise AttributeError(
            f"Column index {column_index} out of range "
            f"(table has {len(columns)} columns)"
        )

    column = columns[column_index]
    sanitized = _sanitize_user_name(column._name) if column._name is not None else None
    if sanitized is None or sanitized != base_name:
        raise AttributeError(
            f"Column {column_index} is '{column._name}' "
            f"(sanitizes to '{sanitized}'), not '{base_name}'"
        )
    return column_index


def mapped_column_index(column_map, attr, columns):
    """Resolve dot access from metadata without loading deferred values."""
    position = column_map.get(attr.lower())
    if isinstance(position, tuple):
        raise _ambiguous(columns, attr, position)
    if position is None:
        return resolve_indexed_attribute(columns, attr)
    return position


def build_column_map(table, changed_column=None, *, warn_duplicates=True):
    """Build the sanitized attribute-name map."""
    column_map = {}
    groups = {}
    columns = tuple(iter_columns(table))
    for index, column in enumerate(columns):
        collision = None
        if column._name is not None:
            collision = _reserved_collision(column._name)
            if (
                collision is not None
                and collision not in table._warned_collisions
            ):
                table._warned_collisions.add(collision)
                if _is_python_keyword(collision):
                    warnings.warn(
                        f"Column '{column._name}' collides with the reserved "
                        f"Python keyword '{collision}': dot access "
                        f"'t.{collision}' is invalid Python syntax. "
                        f"Use 't.{collision}_' or "
                        f"'t[{column._name!r}]' when unique. "
                        f"Use t.cols({index}) to select by position.",
                        UserWarning,
                        stacklevel=3,
                    )
                else:
                    warnings.warn(
                        f"Column '{column._name}' collides with the reserved "
                        f"method/attribute '{collision}': dot access "
                        f"'t.{collision}' returns the method, not this column. "
                        f"Use 't.{collision}_' or "
                        f"'t[{column._name!r}]' when unique. "
                        f"Use t.cols({index}) to select by position.",
                        UserWarning,
                        stacklevel=3,
                    )

        base = _sanitize_user_name(column._name) if column._name is not None else None
        if base is None:
            column_map[f"col{index}_"] = index
            continue
        positions = groups.setdefault(base, [])
        if positions:
            other = columns[positions[0]]
            if warn_duplicates and (
                changed_column is None
                or column is changed_column
                or other is changed_column
            ):
                warnings.warn(
                    f"Duplicate column name '{base}' "
                    f"(from '{other._name}' and '{column._name}'). "
                    "Bare access is ambiguous. Use indexed accessors shown by t._.",
                    UserWarning,
                    stacklevel=3,
                )
        positions.append(index)

    for base, positions in groups.items():
        if len(positions) == 1:
            column_map[base] = positions[0]
        else:
            column_map[base] = tuple(positions)
            for index in positions:
                column_map[_disambiguate(base, index)] = index
        if base.endswith("_") and _is_python_keyword(base[:-1]):
            # Preserve programmatic getattr(t, "class") as a hidden alias.
            column_map[base[:-1]] = column_map[base]
    return column_map


def refresh_column_map(
    table,
    *,
    changed_column=None,
    warn_duplicates=True,
):
    """Refresh cached attribute metadata after a name/layout change."""
    object.__setattr__(
        table,
        '_column_map',
        build_column_map(
            table,
            changed_column=changed_column,
            warn_duplicates=warn_duplicates,
        ),
    )


def attribute_names(table):
    """Return ordinary attributes plus the current sanitized column names."""
    usable = {name for name, pos in table._column_map.items() if isinstance(pos, int)}
    return usable | set(object.__dir__(table))


def get_attribute(table, attr, fallback):
    """Resolve Table column dot access, including indexed accessors."""
    columns = table._storage

    column_index = mapped_column_index(table._column_map, attr, columns)
    if column_index is not None:
        return columns[column_index]

    try:
        return fallback(attr)
    except AttributeError:
        raise AttributeError(
            f"{table.__class__.__name__!s} object has no attribute '{attr}'"
        )


def columns(table, key=None):
    """Return one or more structural columns by position."""
    reject_boolean_position(key)
    if isinstance(key, int):
        try:
            return table._storage[key]
        except IndexError:
            raise SerifIndexError(
                f"Column index {key} out of range "
                f"(table has {len(table._storage)} columns)"
            ) from None
    if isinstance(key, slice):
        return table._storage.to_tuple()[key]
    if key is None:
        return table._storage.to_tuple()
    raise SerifTypeError("cols() accepts a single integer position or a slice")


def column_names(table):
    return [column._name for column in iter_columns(table)]


def to_dict(table):
    """Serialize a table to a column-oriented dict of Python lists."""
    result = {}
    positions = {}
    for index, column in enumerate(iter_columns(table)):
        key = column._name if column._name is not None else f"col{index}_"
        try:
            previous = positions.get(key)
        except TypeError:
            raise SerifTypeError(
                f"Cannot export column {index} to dict: column name {key!r} "
                "is not hashable. Rename the column first."
            ) from None
        if previous is not None:
            raise SerifValueError(
                "to_dict() requires unique export keys; columns "
                f"{previous} and {index} both map to {key!r}. Rename one of "
                "the columns or export the columns as ordered pairs."
            )
        positions[key] = index
        result[key] = list(column._storage)
    return result


def resolve_column(table, spec):
    """Resolve a string or existing Vector column specification."""
    if isinstance(spec, str):
        return table[spec]
    if isinstance(spec, Vector):
        return spec
    raise SerifTypeError(
        "Column specification must be string or Vector, "
        f"got {type(spec).__name__}"
    )


def rename_columns(table, mapping):
    """Return a new Table with simultaneous owner-addressed renames."""
    original_columns = tuple(iter_columns(table))
    copied_columns = [column.copy() for column in original_columns]

    seen = set()
    for key, new_name in mapping.items():
        if isinstance(key, bool):
            raise SerifTypeError(
                "rename_columns mapping keys must be column names (str) "
                "or indexes (int), "
                f"not bool: {key!r}"
            )
        if isinstance(key, int):
            if not 0 <= key < len(copied_columns):
                raise SerifKeyError(
                    f"Column index {key} out of range "
                    f"(table has {len(copied_columns)} columns)"
                )
            index = key
        else:
            index = resolve_column_key(original_columns, key, table._column_map)
        claim_target(seen, index, "column")
        copied_columns[index]._name = new_name

    return from_columns_nocopy(_table_class(), copied_columns)


def drop(table, *names):
    """Return a new Table without the selected named columns."""
    if len(names) == 1 and isinstance(names[0], (list, tuple)):
        names = tuple(names[0])

    source_columns = tuple(iter_columns(table))
    drop_set = {
        resolve_column_key(source_columns, name, table._column_map) for name in names
    }
    kept = [
        column for i, column in enumerate(source_columns) if i not in drop_set
    ]
    require_table_shape(len(table), len(kept))
    return _table_class()(kept)


def compose_vector(vector, other):
    """Compose a Vector with one or more columns through ``>>``."""
    if (
        vector._dtype is not None
        and vector._dtype.kind in (bool, int)
        and isinstance(other, int)
    ):
        warnings.warn(
            "The behavior of >> and << have been overridden for "
            "concatenation. Use .bit_lshift()/.bit_rshift() to shift bits.",
            stacklevel=2,
        )

    if type(other).__name__ == 'Table':
        return Vector((vector,) + other.cols())
    if isinstance(other, Vector):
        return Vector((vector,) + (other,))
    if isinstance(other, dict):
        columns = [vector]
        for name, values in other.items():
            if not isinstance(values, Vector):
                values = Vector(values)
            columns.append(
                values.alias(name) if values._name != name else values
            )
        return Vector(columns)
    if isinstance(other, Iterable) and not isinstance(
        other,
        (str, bytes, bytearray),
    ):
        return Vector([vector, Vector(tuple(value for value in other))])
    if len(vector) == 0:
        return Vector((other,), dtype=vector._dtype)
    raise SerifTypeError(
        "Cannot add a column of constant values. "
        "Try using Vector.filled(value, length)."
    )


def compose(table, other):
    """Append one or more columns through Table's ``>>`` operator."""
    Table = _table_class()

    if (
        table._dtype is not None
        and table._dtype.kind in (bool, int)
        and isinstance(other, int)
    ):
        warnings.warn(
            "The behavior of >> and << have been overridden. "
            "Use .bit_lshift()/.bit_rshift() to shift bits.",
            stacklevel=2,
        )

    if isinstance(other, dict):
        named_columns = []
        for column_name, values in other.items():
            if isinstance(values, Vector):
                column = values.copy()
            elif isinstance(values, Iterable) and not isinstance(
                values,
                (str, bytes, bytearray),
            ):
                column = Vector(values)
            else:
                raise SerifValueError(
                    f"Column '{column_name}' value must be iterable "
                    "(list, Vector, etc.), not scalar. "
                    f"Use Vector.filled({values!r}, {len(table)}) for "
                    "scalar broadcast."
                )

            if table._storage and len(column) != table._length:
                raise SerifValueError(
                    f"Column '{column_name}' has length {len(column)}, "
                    f"expected {table._length}"
                )

            column._name = column_name
            if _sanitize_user_name(column_name) in table._column_map:
                warnings.warn(
                    f"Adding column with name '{column_name}' which already "
                    "exists in the table. Consider renaming to avoid "
                    "confusion.",
                    UserWarning,
                    stacklevel=3,
                )
            named_columns.append(column)

        return Table(tuple(iter_columns(table)) + tuple(named_columns))

    if isinstance(other, Table):
        if (
            table._dtype is not None
            and not table._dtype.nullable
            and other.schema() is not None
            and not other.schema().nullable
            and table._dtype.kind != other.schema().kind
        ):
            raise SerifTypeError(
                "Cannot concatenate two typesafe Vectors of different types"
            )
        return Vector(
            tuple(iter_columns(table)) + tuple(iter_columns(other)),
            dtype=table._dtype,
        )
    if isinstance(other, Vector):
        return Vector(
            tuple(iter_columns(table)) + (other,),
            dtype=table._dtype,
        )
    if isinstance(other, Iterable) and not isinstance(
        other,
        (str, bytes, bytearray),
    ):
        return Vector(
            tuple(iter_columns(table)) + (Vector(other),),
            dtype=table._dtype,
        )
    if len(table) == 0:
        return Vector((other,), dtype=table._dtype)
    raise SerifTypeError(
        "Cannot add a column of constant values. "
        "Try using Vector.filled(value, length)."
    )


def initialize_table_state(table, length, column_map=None, warned=()):
    """Initialize internal Tables that bypass Table and Vector constructors."""
    object.__setattr__(table, '_dtype', None)
    object.__setattr__(table, '_name', None)
    object.__setattr__(table, '_repr_rows', None)
    object.__setattr__(table, '_batch_edit', None)
    object.__setattr__(table, '_length', length)
    object.__setattr__(table, '_column_map', column_map)
    object.__setattr__(table, '_warned_collisions', set(warned))


def from_columns_nocopy(cls, columns, *, warn_duplicates=True):
    """Assemble a Table from freshly owned, pre-built Vector columns."""
    table = object.__new__(cls)
    initialize_table_state(table, len(columns[0]) if columns else 0)
    object.__setattr__(
        table,
        '_storage',
        TupleStorage.from_iterable(tuple(columns), nullable=False),
    )
    adopt_columns(table)
    refresh_column_map(table, warn_duplicates=warn_duplicates)
    return table
