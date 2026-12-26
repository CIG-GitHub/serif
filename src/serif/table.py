from ._validation import reject_boolean_position
from ._validation import require_table_shape
from .vector import Vector
from ._table import aggregation as _aggregation
from ._table import coalesce as _coalesce
from ._table import columns as _columns
from ._table import joins as _joins
from ._table import lifting as _lifting
from ._table import mutation as _mutation
from ._table import rows as _rows
from ._table import selection as _selection
from ._table import sort as _sort
from ._table import transpose as _transpose
from ._table import window as _window
from ._table.row import Row
from ._table.row import iter_rows as _iter_rows


from .errors import SerifIndexError
from .errors import SerifValueError
from .errors import SerifTypeError


class Table(Vector):
    """A two-dimensional collection of equal-length columns.

    Parameters
    ----------
    initial : dict or sequence, optional
        A dict supplies named columns. A sequence of Vectors supplies columns.
        Rectangular nested lists or tuples supply rows.
    dtype : type or Schema, optional
        For individual column types, supply explicitly typed Vectors.
    name : str, optional
        Table label, available as table_name.

    Inspect columns with t._ and select rows with t[mask]. Use t >> other
    to add columns or t << other to append rows. Both return new tables.
    Write through t[row, column] to change the table. Previously read
    columns keep their values.

    Examples
    --------
    >>> from serif import Table
    >>> t = Table({"Unit price": [3, 4], "qty": [2, 1]})
    >>> priced = t >> {"total": t.unit_price * t.qty}
    >>> list(priced.total)
    [6, 4]
    """
    _length = None
    _repr_rows = None  # Optional table-specific repr row count override
    _ndims = 2
    _batch_edit = None
    
    def __new__(cls, initial=(), dtype=None, name=None):
        """Allocate a Table without inferring a one-dimensional Vector type."""
        return super(Vector, cls).__new__(cls)

    def __init__(self, initial=(), dtype=None, name=None):
        """Build equal-length columns from named data, Vectors or rows. See Table."""
        # Handle dict initialization {name: values, ...}
        if isinstance(initial, dict):
            # An existing 1-D vector snapshots via copy() — O(1) storage
            # share with the dict key as its name, schema and backend
            # preserved (a _Category stays categorical), matching how the
            # list path treats vectors. Re-wrapping through Vector(...)
            # would re-walk and re-infer the whole column. Everything else
            # builds through the constructor as before.
            initial = [
                values.copy(name=col_name)
                if isinstance(values, Vector) and values.ndims() == 1
                else Vector(values, name=col_name)
                for col_name, values in initial.items()
            ]

        # Handle list-of-lists (or list-of-iterables that aren't Vectors/Tables)
        elif (
            isinstance(initial, (list, tuple))
            and initial
            and all(isinstance(row, (list, tuple)) and not isinstance(row, Vector) for row in initial)
        ):
            inner_lengths = [len(row) for row in initial]
            if len(set(inner_lengths)) == 1:
                require_table_shape(len(initial), len(initial[0]))
                # Uniform inner lengths → treat as row-major, transpose to columns
                initial = [Vector(list(col)) for col in zip(*initial)]
            else:
                # Jagged → treat as columns (invariant check will fire if lengths differ)
                initial = [Vector(col) for col in initial]

        # Enforce invariant #2 (docs/invariants.md): all columns equal length.
        # Without this, _length silently truncates to the first column.
        if initial:
            lengths = {len(col) for col in initial}
            if len(lengths) > 1:
                raise SerifValueError(
                    "Table() expected all columns to have the same length.\n"
                    f"Received column lengths {sorted(lengths)}.\n"
                    "Supply one value per row in each column."
                )

        self._length = len(initial[0]) if initial else 0
        
        # Snapshot columns to enforce value semantics. copy() shares the
        # immutable storage (rebuild-on-write makes a share a true snapshot),
        # so this is O(1) per column — no aliasing: a write to either side
        # rebinds that side a new storage. copy() preserves names on every
        # Vector flavor, so no separate name save/restore is needed.
        if initial:
            initial = tuple(vec.copy() for vec in initial)
        else:
            initial = ()
        
        # Set _dtype to None explicitly since Table bypasses Vector.__new__
        self._dtype = None
        self._column_map = None
        self._batch_edit = None
        # Reserved-method collisions warn once per name per table.
        self._warned_collisions = set()
        
        # Call parent constructor
        super().__init__(initial, dtype=dtype, name=name)

        # Columns become read-only values at the Table ownership boundary.
        _columns.adopt_columns(self)
        
        # Build column map
        _columns.refresh_column_map(self)

    def __len__(self):
        """Return the number of rows. Use len(t.cols()) for the column count."""
        # Every constructor records the row count, including zero-column tables.
        return self._length

    @property
    def shape(self):
        """Return (row count, column count)."""
        return (self._length, len(self._schema_columns()))

    @property
    def table_name(self):
        """Get the table's name (None if unnamed). Set via `t.table_name = ...`.

        A Table is structurally a Vector of columns, but its name is a TABLE
        name — so the Vector-level `.vector_name` is de-linked here (it raises)
        and this is the accessor to use.
        """
        return self._name

    @property
    def vector_name(self):
        """Unavailable on Tables. Use table_name instead."""
        # De-linked from Vector: a Table's name is a table_name.
        raise AttributeError(
            "Table has no 'vector_name' — use '.table_name'."
        )

    def __dir__(self):
        """Return list of available attributes including sanitized column names."""
        return _columns.attribute_names(self)
    
    def cols(self, key=None):
        """Access columns positionally: cols() → tuple of all columns,
        cols(i) → single column, cols(slice) → tuple of columns."""
        if isinstance(key, int) and not isinstance(key, bool):
            try:
                return self._column_at(key)
            except IndexError:
                count = len(self._schema_columns())
                if -count <= key < count:
                    raise  # Preserve failures inside a deferred loader.
                raise SerifIndexError(
                    f"Column index {key} out of range (table has {count} columns)"
                ) from None
        reject_boolean_position(key)
        if isinstance(key, slice):
            return self._storage.to_tuple()[key]
        if key is None:
            return self._storage.to_tuple()
        raise SerifTypeError("cols() accepts a single integer position or a slice")

    def column_names(self):
        """Return list of column names (original names, not sanitized).

        Returns
        -------
        list
            List of column names. None for unnamed columns.

        Examples
        --------
        >>> from serif import Table
        >>> t = Table({'x': [1, 2], 'y': [3, 4]})
        >>> t.column_names()
        ['x', 'y']
        """
        return [column._name for column in self._schema_columns()]

    def _schema_columns(self):
        """Resolve names and shape without loading deferred values."""
        return self._storage

    def _column_at(self, index):
        """Read a single resolved column."""
        return self._storage[index]

    def to_dict(self):
        """Serialize table to a column-oriented dict of plain Python lists.

        Intended for transport/export only — not a lossless round-trip.
        Column names fall back to positional keys ('col0_', 'col1_', ...)
        for unnamed columns. Export keys must be unique; a collision raises
        instead of silently dropping an earlier column.

        Returns
        -------
        dict
            {'column_name': [v0, v1, ...], ...}

        Examples
        --------
        >>> from serif import Table
        >>> t = Table({'x': [1, 2], 'y': [3, 4]})
        >>> t.to_dict()
        {'x': [1, 2], 'y': [3, 4]}
        """
        return _columns.to_dict(self)

    # ------------------------------------------------------------------
    # Vector-surface conformance
    # ------------------------------------------------------------------

    @classmethod
    def filled(cls, value, length, typesafe=False):
        """Raises SerifTypeError. Build named columns with Vector.filled(value, length)."""
        raise SerifTypeError(
            "Table.filled() is ambiguous because a table has columns. "
            "Build named filled columns instead, e.g. "
            "Table({'x': Vector.filled(value, length)})."
        )

    def cast(self, target_type):
        """Cast every column to *target_type*, preserving table structure."""
        return _lifting.cast(self, target_type)

    def to_object(self):
        """Return a table whose columns all use object dtype."""
        return _lifting.to_object(self)

    def fillna(self, value):
        """Return a new Table replacing None in every column with the same value."""
        return _lifting.fillna(self, value)

    def coalesce(self, *others):
        """Return the first known cell at each position across same-shaped Tables."""
        return _coalesce.coalesce(self, *others)

    def is_na(self):
        """Return a same-shaped bool Table marking null cells."""
        return _lifting.is_na(self)

    def is_type(self, types):
        """Return a same-shaped bool Table applying ``isinstance`` per cell."""
        return _lifting.is_type(self, types)

    def is_in(self, members):
        """Test membership per cell. Missing cells match None or otherwise yield None."""
        return _lifting.is_in(self, members)

    def dropna(self):
        """Return rows having no null cells (complete-case filtering)."""
        return _rows.dropna(self)

    def unique(self):
        """Return the first occurrence of each distinct row, in source order."""
        return _rows.unique(self)

    def __getattr__(self, attr):
        """Access columns by sanitized attribute name using pre-computed column map."""
        index = _columns.mapped_column_index(self._column_map, attr, self._schema_columns())
        if index is None:
            raise AttributeError(f"{type(self).__name__} object has no attribute '{attr}'")
        return self._column_at(index)

    def __setattr__(self, attr, value):
        """Intercept column assignments (t.colname = vec) to update underlying columns."""
        return _mutation.setattr(self, attr, value)

    def rename_columns(self, mapping):
        """Return a NEW Table with columns renamed per {old: new}.

        Non-mutating (matches drop / pandas / polars). Keys may be:
          - a name or alias (str) identifying exactly one column
          - a zero-based column index (int), including for duplicate names

        Renames resolve against the original layout (simultaneous), so
        {'a': 'b', 'b': 'c'} does not cascade. Raises SerifKeyError for a
        missing name, an ambiguous name, or an out-of-range index.
        """
        return _columns.rename_columns(self, mapping)

    def drop(self, *names):
        """Return a NEW Table without the named column(s).

        Non-mutating — the original table is unchanged (like rename_columns).
        Names may be passed as varargs or a single
        list/tuple: `t.drop('a')`, `t.drop('a', 'b')`, `t.drop(['a', 'b'])`.
        Raises SerifKeyError if any name is missing or ambiguous.
        """
        return _columns.drop(self, *names)

    @property
    def T(self):
        """Return a new Table exchanging rows and columns."""
        return _transpose.transpose(self)

    def __getitem__(self, key):
        """Select a row, column, row subset or two-axis region.

        t[i] reads a row, t["x"] reads a column, and t[i, "x"] reads one cell.
        Use t[mask] for rows and t[:, i] for a column by position.
        """
        if isinstance(key, str):
            index = _columns.resolve_column_key(self._schema_columns(), key, self._column_map)
            return self._column_at(index)
        return _selection.getitem(self, key)

    def __setitem__(self, key, value):
        """
        Support for 2D assignment:
        1. t[row, col] = scalar
        2. t[row_idx, :] = [values]  (Row assignment)
        3. t[row_slice, col_slice] = other_table (Region assignment)

        Owner-addressed mutation: read through the column, write through
        the table. Outside a batch() scope each write REPLACES the target
        column with a freshly rebuilt one, so everything already read out
        — copies, slices, filtered results, and the column objects
        themselves — keeps its value. Inside a batch() scope, writes land
        in place on the scope's private buffers.
        """
        return _mutation.setitem(self, key, value)

    def batch(self):
        """
        Bulk-edit scope — the fast path for imperative point-write loops.

        Everyday mutation doesn't need this. Write through the table:

            t[t.v == 'old', 'v'] = 'new'     # conditional update
            t[3, 'v'] = 5                    # one cell
            t.v = t.v.fillna(0)              # column replacement

        Each such statement rebuilds the column once (O(n)) — fine for
        any number of rows, quadratic only if you WRITE IN A LOOP. That
        loop is what batch() is for: entering copies each column's
        buffers once (un-sharing), then every write inside lands raw and
        O(1), and writable columns accept vector-addressed writes:

            with t.batch() as m:
                for i in hot_indices:
                    m.v[i] = fix(m.v[i])     # read-modify-write, O(1) each

        Observable semantics are identical to table-addressed writes —
        snapshots taken before the scope (copies, slices, filtered
        results, read-out columns) are untouched by construction; only
        the speed differs. Exiting makes every column read-only again, including column
        refs that escaped the scope. Nesting raises; an exception
        mid-scope leaves the table partially mutated (no rollback).
        """
        return _mutation.batch(self)

    def __iter__(self):
        """
        Iterate over distinct, stable Row values.
        Rows share a column snapshot captured when iteration starts.
        """
        return _iter_rows(self)

    def __repr__(self):
        """Return a preview of the columns, rows and shape."""
        from .display import _printr
        return _printr(self)

    def _elementwise_compare(self, other, op):
        """
        Table comparisons return a Table of bool columns, same shape as self.

        Table vs Table pairs columns positionally; anything else (scalar,
        Vector, plain iterable) broadcasts to every column — mirroring how
        Table arithmetic broadcasts. Column names are preserved from the
        left side, matching Table arithmetic.
        """
        return _lifting.compare(self, other, op)

    def _lift_comparison_from(self, left, op):
        """Lift ``left op self`` for a nested right-hand operand."""
        return _lifting.compare_from(self, left, op)

    def _lift_operation_from(
        self,
        left,
        op_func,
        op_symbol,
    ):
        """Lift ``left op self`` for a nested right-hand operand."""
        return _lifting.operation_from(
            self,
            left,
            op_func,
            op_symbol,
        )

    def _lift_logical_from(self, left, kleene_func):
        """Lift a logical operation from a scalar Vector into this Table."""
        return _lifting.logical_from(self, left, kleene_func)

    def __rshift__(self, other):
        """Return a new Table with columns appended from a dict, Vector or Table.

        For example, t >> {"total": t.price * t.qty} leaves t unchanged.
        Use t >>= other to append columns in place.
        """
        return _columns.compose(self, other)


    def __irshift__(self, other):
        """Append columns in place, preserving the identity of this Table."""
        return _mutation.compose_in_place(self, other, _columns.compose)

    def __ilshift__(self, other):
        """Append rows in place, pairing columns by position."""
        return _mutation.compose_in_place(self, other, _rows.concatenate)

    def __lshift__(self, other):
        """Append rows in a new Table, pairing columns by position."""
        return _rows.concatenate(self, other)

    def __neg__(self):
        """Return -self column by column."""
        return _lifting.neg(self)

    def __pos__(self):
        """Return +self column by column."""
        return _lifting.pos(self)

    def __abs__(self):
        """Return abs(self) column by column."""
        return _lifting.abs(self)

    def __invert__(self):
        """Return ~self column by column."""
        return _lifting.invert(self)

    def __and__(self, other):
        """Return self & other column by column."""
        return _lifting.bit_and(self, other)

    def __or__(self, other):
        """Return self | other column by column."""
        return _lifting.bit_or(self, other)

    def __xor__(self, other):
        """Return self ^ other column by column."""
        return _lifting.bit_xor(self, other)

    def __rand__(self, other):
        """Return other & self column by column."""
        return _lifting.rbit_and(self, other)

    def __ror__(self, other):
        """Return other | self column by column."""
        return _lifting.rbit_or(self, other)

    def __rxor__(self, other):
        """Return other ^ self column by column."""
        return _lifting.rbit_xor(self, other)
    
    def __add__(self, other):
        """Return self + other column by column."""
        return _lifting.add(self, other)
    
    def __sub__(self, other):
        """Return self - other column by column."""
        return _lifting.sub(self, other)
    
    def __mul__(self, other):
        """Return self * other column by column."""
        return _lifting.mul(self, other)
    
    def __truediv__(self, other):
        """Return self / other column by column."""
        return _lifting.truediv(self, other)
    
    def __floordiv__(self, other):
        """Return self // other column by column."""
        return _lifting.floordiv(self, other)
    
    def __mod__(self, other):
        """Return self % other column by column."""
        return _lifting.mod(self, other)
    
    def __pow__(self, other):
        """Return self ** other column by column."""
        return _lifting.pow(self, other)

    def __radd__(self, other):
        """Return other + self column by column."""
        return _lifting.radd(self, other)

    def __rmul__(self, other):
        """Return other * self column by column."""
        return _lifting.rmul(self, other)

    def __rsub__(self, other):
        """Return other - self column by column."""
        return _lifting.rsub(self, other)

    def __rtruediv__(self, other):
        """Return other / self column by column."""
        return _lifting.rtruediv(self, other)

    def __rfloordiv__(self, other):
        """Return other // self column by column."""
        return _lifting.rfloordiv(self, other)

    def __rmod__(self, other):
        """Return other % self column by column."""
        return _lifting.rmod(self, other)

    def __rpow__(self, other):
        """Return other ** self column by column."""
        return _lifting.rpow(self, other)

    def bit_lshift(self, other):
        """Return a new Table shifting each integer column left by other bits."""
        return _lifting.bit_lshift(self, other)

    def bit_rshift(self, other):
        """Return a new Table shifting each integer column right by other bits."""
        return _lifting.bit_rshift(self, other)

    def inner_join(self, other, left_on, right_on, expect_left_unique=False, expect_right_unique=True):
        """Return matching row pairs only.

        Parameters
        ----------
        other : Table
            Right side of the join.
        left_on, right_on : str, Vector or sequence
            Corresponding names or aligned keys. Keys containing None never match.
        expect_left_unique, expect_right_unique : bool
            Reject repeated non-null keys on the indicated side. Only the right
            side must be unique by default.

        Returns
        -------
        Table
            A new table. Uniquely paired, same-named key columns share one
            output column. External Vectors participate only in matching.
        """
        return _joins.inner_join(
            self,
            other,
            left_on,
            right_on,
            expect_left_unique=expect_left_unique,
            expect_right_unique=expect_right_unique,
        )

    def left_join(self, other, left_on, right_on, expect_left_unique=False, expect_right_unique=True):
        """Keep all left rows, filling unmatched right cells with None.

        Parameters
        ----------
        other : Table
            Right side of the join.
        left_on, right_on : str, Vector or sequence
            Corresponding names or aligned keys. Keys containing None never match.
        expect_left_unique, expect_right_unique : bool
            Reject repeated non-null keys on the indicated side. Only the right
            side must be unique by default.

        Returns
        -------
        Table
            A new table. Uniquely paired, same-named key columns share one
            output column. External Vectors participate only in matching.
        """
        return _joins.left_join(
            self,
            other,
            left_on,
            right_on,
            expect_left_unique=expect_left_unique,
            expect_right_unique=expect_right_unique,
        )

    def full_join(self, other, left_on, right_on, expect_left_unique=False, expect_right_unique=False):
        """Keep matches and unmatched rows from both sides, padding with None.

        Parameters
        ----------
        other : Table
            Right side of the join.
        left_on, right_on : str, Vector or sequence
            Corresponding names or aligned keys. Keys containing None never match.
        expect_left_unique, expect_right_unique : bool
            Reject repeated non-null keys on the indicated side. Both default
            to False.

        Returns
        -------
        Table
            A new table. Uniquely paired, same-named key columns share one
            output column. External Vectors participate only in matching.
        """
        return _joins.full_join(
            self,
            other,
            left_on,
            right_on,
            expect_left_unique=expect_left_unique,
            expect_right_unique=expect_right_unique,
        )

    def aggregate(self, groupby=None, aggregations=None):
        """Return one row per group in first-appearance order.

        Parameters
        ----------
        groupby : str, Vector or list, optional
            Column names or aligned keys. Omit to reduce the whole table.
        aggregations : dict
            Map output names to bound methods such as t.x.sum or callables
            taking a group Table. Pass the method without calling it.
            A bound block reduction prefixes each column name with the output key.

        Raises
        ------
        SerifTypeError
            If a calculation returns a Vector instead of a scalar cell.

        Examples
        --------
        >>> from serif import Table
        >>> t = Table({"team": ["A", "B", "A"], "x": [3, 4, 5]})
        >>> list(t.aggregate("team", {"total": t.x.sum}).total)
        [8, 4]

        For ordered picks, sort first and bind the reduction to the sorted table.
        For example, s.aggregate("team", {"last_": s["day", "x"].last})
        returns last_day and last_x. Use window() to keep every input row.
        """
        return _aggregation.aggregate(
            self,
            groupby=groupby,
            aggregations=aggregations,
        )

    def window(self, groupby, aggregations=None):
        """Repeat each group's result on its input rows in source order.

        Parameters
        ----------
        groupby : str, Vector or list
            Column names or aligned partition keys.
        aggregations : dict
            Map output names to bound Vector methods or scalar functions of
            a group Table. Multi-column block reductions are unsupported.

        Returns
        -------
        Table
            Group keys and result columns. Each row gets the full group result.

        Examples
        --------
        >>> from serif import Table
        >>> t = Table({"team": ["A", "B", "A"], "x": [3, 4, 5]})
        >>> list(t.window("team", {"total": t.x.sum}).total)
        [8, 4, 8]
        """
        return _window.window(
            self,
            groupby=groupby,
            aggregations=aggregations,
        )

    def sort_by(self, by, reverse=False, na_last=True):
        """
        Return a new Table sorted by one or more keys.

        Parameters
        ----------
        by : Vector | str | sequence[Vector | str]
            Sort key(s). Each key may be:
            - a Vector (typically a column from this table), or
            - a column name (string), resolved via self[<name>].
        reverse : bool | sequence[bool], default False
            Sort order for each key:
            - bool: same order for all keys
            - sequence[bool]: per-key reverse flag, must match length of `by`.
        na_last : bool, default True
            If True, None sorts after all valid values.
            If False, None sorts before all valid values.

        Notes
        -----
        - Sorting is stable.
        - The table is not modified in place; a new Table is returned.

        Examples
        --------
        >>> from serif import Table
        >>> t = Table({"team": ["A", "B", "A"], "score": [1, 2, 3]})
        >>> ranked = t.sort_by(["team", "score"], reverse=[False, True])
        >>> list(ranked.score)
        [3, 1, 2]
        """
        return _sort.sort_by(self, by, reverse=reverse, na_last=na_last)

    def to_parquet(self, path: str) -> None:
        """Write this Table to a Parquet file. See serif.write_parquet for details."""
        from .io.parquet import write_parquet
        write_parquet(self, path)

    @classmethod
    def from_parquet(cls, path: str) -> 'Table':
        """Read a Parquet file into a Table. See serif.read_parquet for details."""
        from .io.parquet import read_parquet
        return read_parquet(path)

    @classmethod
    def _from_columns_nocopy(
        cls,
        columns: list,
        *,
        warn_duplicates: bool = True,
    ) -> 'Table':
        """
        Assemble a Table from pre-built, freshly-owned Vector columns without
        deep-copying them.  The caller guarantees that no external reference to
        any column exists (i.e. the caller just constructed them).

        Used by read_parquet to skip the O(n*cols) copy that Table.__init__
        normally performs for aliasing safety.
        """
        return _columns.from_columns_nocopy(
            cls,
            columns,
            warn_duplicates=warn_duplicates,
        )

    @property
    def _(self):
        """
        Column schema listing: one row per column with the dot-accessor
        name, dtype, and the original name where sanitization changed it.

            .some_string          str     'some string'
            .some_other_strings   str     'some other strings'
            .a_number             int     'a number'
            .a_float              float   'a float'

        Reads column metadata only — never scans data — so it is free at
        any table size. Shows every column (up to 1000).
        """
        from .display import _SchemaView
        return _SchemaView(self)


# Imported after Table is defined so the deferred subclass can inherit it.
from ._table.deferred import MaskedTable
