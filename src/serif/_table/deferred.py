"""Deferred Table coordination."""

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

    def _column_at(self, idx):
        cache = self._gathered
        if cache is None:
            return self._mat[idx]
        if idx < 0:
            idx += len(self._captured)
        col = cache.get(idx)
        if col is None:
            if not 0 <= idx < len(self._captured):
                raise IndexError(idx)
            col = self._loader(idx)
            _columns.adopt_columns(self, (col,))
            cache[idx] = col
        return col

    @property
    def _storage(self):
        if self._mat is None:
            # Reuse columns already handed out. Only release the snapshot
            # after every load succeeds.
            cols = tuple(self._column_at(i) for i in range(len(self._captured)))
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

    def _schema_columns(self):
        columns = self._captured
        return self._mat if columns is None else columns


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
