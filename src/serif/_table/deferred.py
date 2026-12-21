"""Deferred Table coordination."""

from .._validation import reject_boolean_position
from ..errors import SerifIndexError
from .._vector.selection import popcount
from .._vector.storage import TupleStorage
from ..table import Table
from . import columns as _columns


class DeferredTable(Table):
    """Load columns once, then behave like an eager Table on full access.

    A source supplies num_rows, schema_columns() and load_column(index, mask).
    Schema columns are metadata only. A masked child captures the loader and
    private column shells so it survives materialization or edits of its parent.
    """

    _mat = None
    _captured = None
    _gathered = None
    _loader = None

    def __new__(cls, *args, **kwargs):
        return object.__new__(cls)

    def __init__(self, source):
        metadata = Table._from_columns_nocopy(
            list(source.schema_columns()), warn_duplicates=False,
        )
        columns = tuple(metadata.cols())
        self._initialize(metadata, columns, source.num_rows, source.load_column)
        _columns.adopt_columns(self, columns)

    def _initialize(self, metadata, columns, length, loader):
        # Maps are replaced on writes. Warning history is copied per table.
        _columns.initialize_table_state(
            self, length, metadata._column_map, metadata._warned_collisions,
        )
        object.__setattr__(self, '_captured', columns)
        object.__setattr__(self, '_loader', loader)
        object.__setattr__(self, '_gathered', {})
        object.__setattr__(self, '_mat', None)

    def _gather_column(self, idx):
        col = self._gathered.get(idx)
        if col is None:
            col = self._loader(idx)
            _columns.adopt_columns(self, (col,))
            self._gathered[idx] = col
        return col

    @property
    def _storage(self):
        if self._mat is None:
            # Reuse columns already handed out. Only release the snapshot
            # after every load succeeds.
            cols = tuple(self._gather_column(i) for i in range(len(self._captured)))
            storage = TupleStorage.from_iterable(cols, nullable=False)
            object.__setattr__(self, '_storage', storage)
        return self._mat

    @_storage.setter
    def _storage(self, value):
        object.__setattr__(self, '_mat', value)
        if self._captured is not None:
            object.__setattr__(self, '_captured', None)
            object.__setattr__(self, '_gathered', None)
            object.__setattr__(self, '_loader', None)

    def _snapshot(self):
        """Detach a loader from this table before it can latch or mutate."""
        columns = tuple(col.copy() for col in self._captured)
        cached = {i: col.copy() for i, col in self._gathered.items()}
        loader = self._loader

        def load(idx, mask):
            col = cached.get(idx)
            return loader(idx, mask) if col is None else col[mask]

        return columns, load

    def __getattr__(self, attr):
        # Resolve even indexed accessors from the captured schema.
        if self._mat is None:
            col_idx = _columns.mapped_column_index(
                self._column_map, attr, self._captured
            )
            if col_idx is not None:
                return self._gather_column(col_idx)
        return Table.__getattr__(self, attr)

    def __getitem__(self, key):
        if self._mat is None:
            if isinstance(key, str):
                return self._gather_column(
                    _columns.resolve_column_key(self._captured, key, self._column_map))
            if isinstance(key, tuple) and key and all(isinstance(k, str) for k in key):
                # Multi-column selection: gather only the named columns.
                # Table() copies each (O(1) share), same as the eager path.
                return Table([self[col_name] for col_name in key])
        return Table.__getitem__(self, key)

    def cols(self, key=None):
        reject_boolean_position(key)
        # Positional single-column access gathers just that column;
        # cols() / cols(slice) return several, so they materialize.
        if self._mat is None and isinstance(key, int):
            idx = key if key >= 0 else key + len(self._captured)
            if not (0 <= idx < len(self._captured)):
                raise SerifIndexError(
                    f"Column index {key} out of range (table has "
                    f"{len(self._captured)} columns)")
            return self._gather_column(idx)
        return Table.cols(self, key)

    # ------------------------------------------------------------------
    # Cheap introspection: exact from the eager popcount, no gathering
    # ------------------------------------------------------------------

    def __len__(self):
        if self._mat is None:
            return self._length
        return Table.__len__(self)

    @property
    def shape(self):
        if self._mat is None:
            n_cols = len(self._captured)
            return (self._length if n_cols else 0, n_cols)
        return Table.shape.fget(self)

    def column_names(self):
        if self._mat is None:
            return [col._name for col in self._captured]
        return Table.column_names(self)

    def _schema_columns(self):
        if self._mat is None:
            return self._captured
        return Table._schema_columns(self)


class MaskedTable(DeferredTable):
    """Snapshot an immutable source and mask. Batch edits use eager selection."""

    def __init__(self, source, mask):
        mask = mask.copy()
        length = popcount(mask._storage)
        if isinstance(source, DeferredTable) and source._mat is None:
            columns, loader = source._snapshot()
        else:
            columns = tuple(col.copy() for col in source._storage)
            loader = None

        def load(idx, outer=None):
            # The outer mask indexes survivors of this mask.
            result = columns[idx][mask] if loader is None else loader(idx, mask)
            return result if outer is None else result[outer]

        self._initialize(source, columns, length, load)
