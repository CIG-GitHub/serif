"""
Categorical vector: ordered string categories backed by integer codes.

A _Category stores values as int codes into a fixed, ordered category list.
The user always sees strings; the int encoding is internal.

Properties:
- categories: tuple[str, ...] — ordered, immutable, no duplicates
- None is allowed (nullable), never appears in categories
- Comparisons use category order, not lexicographic order
- sort_by() respects category order
- Joining with plain string vectors works transparently (value equality)
"""

from __future__ import annotations
from collections.abc import Iterable
from itertools import chain

from ..vector import Vector
from .storage import ArrayStorage
from .storage import concatenate_storages
from .dtype import Schema
from .selection import take_storage
from .._validation import require_bool
from ..errors import SerifValueError, SerifTypeError


# Ordering operators — used to decide raise vs. all-False for unknown scalars
import operator as _op
_ORDERING_OPS = frozenset({_op.lt, _op.le, _op.gt, _op.ge})


class _Category(Vector):
    """String vector with a fixed, ordered category list."""

    _categories: tuple  # ordered category strings
    _code_storage: ArrayStorage  # int codes; -1 sentinel is masked by BitMask

    # Override _ndims from parent
    _ndims = 1


    def __new__(cls, *args, **kwargs):
        return object.__new__(cls)

    def __init__(self, codes: ArrayStorage, categories: tuple, name=None, nullable=False):
        """Internal constructor — use _Category.from_values() externally."""
        self._code_storage = codes
        self._categories = categories
        self._dtype = Schema(str, nullable)
        self._name = name
        self._owner = None
        # _storage must satisfy the base class protocol (iterable of decoded values)
        self._storage = _CategoryStorage(codes, categories)

    # ------------------------------------------------------------------
    # Construction
    # ------------------------------------------------------------------

    @classmethod
    def from_values(cls, values, categories, *, name=None):
        """
        Build a _Category from an iterable of string values and an ordered
        category list.

        Parameters
        ----------
        values : iterable of str | None
        categories : list | tuple | Vector of str
            Defines both membership and order. No duplicates allowed.
        name : str, optional

        Raises
        ------
        SerifValueError
            If any non-None value is not in categories.
        SerifTypeError
            If categories contains non-string elements.
        """
        # Reject unordered collections — iteration order would be arbitrary
        if isinstance(categories, (set, frozenset)):
            raise SerifTypeError(
                "categories must be ordered — use a list or tuple, not a set"
            )

        # Normalise categories
        if isinstance(categories, Vector):
            cat_list = [v for v in categories if v is not None]
        else:
            cat_list = list(categories)

        if not all(isinstance(c, str) for c in cat_list):
            raise SerifTypeError("categories must be strings")
        if len(cat_list) != len(set(cat_list)):
            raise SerifValueError("categories must not contain duplicates")

        cat_tuple = tuple(cat_list)
        cat_index = {c: i for i, c in enumerate(cat_tuple)}

        def encoded_values():
            for v in values:
                if v is None:
                    yield None
                    continue
                if not isinstance(v, str):
                    raise SerifTypeError(
                        f"Categorical values must be strings or None, got {type(v).__name__!r}"
                    )
                if v not in cat_index:
                    raise SerifValueError(
                        f"Value {v!r} is not in the category list {cat_tuple}"
                    )
                yield cat_index[v]

        code_storage = ArrayStorage.from_iterable(
            encoded_values(),
            typecode='q',
            nullable=True,
        )

        return cls(
            code_storage,
            cat_tuple,
            name=name,
            nullable=code_storage._mask is not None,
        )

    # ------------------------------------------------------------------
    # Introspection
    # ------------------------------------------------------------------

    @property
    def categories(self) -> tuple:
        """Ordered category tuple."""
        return self._categories

    def _column_type(self):
        return 'category', self._dtype.nullable, None, self.categories

    def _code_of(self, value: str) -> int:
        """Return the integer code for a string value. Raises if not in categories."""
        try:
            return self._categories.index(value)
        except ValueError:
            raise SerifValueError(f"Value {value!r} is not in the category list {self._categories}")

    # ------------------------------------------------------------------
    # Standard Vector protocol
    # ------------------------------------------------------------------

    def __len__(self):
        return len(self._code_storage)

    def __iter__(self):
        yield from self._storage

    def __getitem__(self, key):
        if isinstance(key, int) and not isinstance(key, bool):
            return self._storage[key]

        # Apply the shared indexing rules to integer codes. This preserves
        # diagnostics and warning behavior without decoding labels or
        # demoting non-scalar selections to a plain string Vector.
        code_vector = Vector._from_storage(
            self._code_storage,
            Schema(int, self._dtype.nullable),
            name=self._name,
        )
        selected = code_vector[key]
        if not isinstance(selected, Vector):
            return None if selected is None else self._categories[selected]

        # The old non-nullable Vector-mask path narrowed nullability to the
        # selected values. Keep that behavior; the other paths preserve the
        # source schema, just as their former plain-Vector fallback did.
        nullable = self._dtype.nullable
        if (
            isinstance(key, Vector)
            and key.schema().kind == bool
            and not key.schema().nullable
        ):
            nullable = selected._storage._mask is not None

        return _Category(
            selected._storage,
            self._categories,
            name=self._name,
            nullable=nullable,
        )

    def copy(self, new_storage=None, name=..., **kwargs):
        if new_storage is None:
            import copy
            return _Category(
                copy.copy(self._code_storage),
                self._categories,
                # Honor the base copy() contract: name defaults to self's,
                # an explicit name overrides (the Table dict path relies
                # on copy(name=key) naming the snapshot).
                name=self._name if name is ... else name,
                nullable=self._dtype.nullable,
            )
        # Explicit replacement values retain the historical plain-Vector
        # inference contract: unlike row selection, they are not guaranteed
        # to belong to this categorical domain. Vector collects a one-shot
        # iterable itself only when inference genuinely requires it.
        return Vector(new_storage)

    def _clone(self, new_storage, dtype=..., name=...):
        """
        Clone from a storage object.

        Base-class _clone would produce a half-initialized _Category (no
        _code_storage), so: a _CategoryStorage rebuilds a real categorical;
        any other storage type means the encoding is gone — decode into a
        plain Vector rather than lie about the type.
        """
        use_dtype = self._dtype if dtype is ... else dtype
        use_name = self._name if name is ... else name
        if isinstance(new_storage, _CategoryStorage):
            return _Category(
                new_storage._codes,
                new_storage._categories,
                name=use_name,
                nullable=use_dtype.nullable if use_dtype is not None else True,
            )
        if use_dtype is None:
            return Vector(new_storage, name=use_name)
        return Vector._from_iterable_known_dtype(
            new_storage,
            use_dtype,
            name=use_name,
        )

    def __lshift__(self, other):
        """Append values without inventing or discarding category metadata."""
        if isinstance(other, _Category):
            if self._categories == other._categories:
                return _Category(
                    concatenate_storages((
                        self._code_storage,
                        other._code_storage,
                    )),
                    self._categories,
                    name=self._name,
                    nullable=(
                        self._dtype.nullable
                        or other._dtype.nullable
                    ),
                )
            return super().__lshift__(other)

        if isinstance(other, Vector):
            return super().__lshift__(other)

        appended = (
            other
            if isinstance(other, Iterable)
            and not isinstance(other, (str, bytes, bytearray))
            else (other,)
        )
        result = _Category.from_values(
            chain(self._storage, appended),
            self._categories,
            name=self._name,
        )
        return _Category(
            result._code_storage,
            self._categories,
            name=self._name,
            nullable=self._dtype.nullable or result._dtype.nullable,
        )

    def _setitem_impl(self, key, value):
        """
        In-place assignment with category enforcement.

        Base _setitem_impl would swap _storage to a TupleStorage while
        _code_storage kept the old values — comparisons would silently use
        stale data. Instead: assign on the decoded values with base key
        semantics (int / slice / mask / index list), then re-encode against
        the SAME category list. Values outside the list raise SerifValueError.
        """
        tmp = Vector._from_storage(self._storage, Schema(str, True))
        tmp[key] = value
        new = _Category.from_values(tmp, self._categories, name=self._name)
        self._code_storage = new._code_storage
        self._dtype = new._dtype
        self._storage = _CategoryStorage(self._code_storage, self._categories)

    # ------------------------------------------------------------------
    # Comparisons — category-order aware
    # ------------------------------------------------------------------

    def _to_code(self, other):
        """Convert a scalar rhs to a code, or return None if incompatible."""
        if isinstance(other, str):
            return self._code_of(other)
        return None

    def _elementwise_compare(self, other, op):
        # Null positions produce unknown comparison results; scalar None
        # equality is rejected before comparing any positions.
        is_ordering = op in _ORDERING_OPS

        if other is None and not is_ordering:
            from .operators import null_literal_compare
            return null_literal_compare(op)

        def _wrap(result):
            return Vector._from_iterable_known_dtype(
                result, Schema(bool, any(v is None for v in result)))

        # vs scalar string
        if isinstance(other, str):
            if other not in self._categories:
                if is_ordering:
                    raise SerifValueError(
                        f"Cannot order-compare: {other!r} is not in the category list {self._categories}"
                    )
                # == unknown value → False; != unknown value → True; null → None
                import operator as _op2
                is_ne = op is _op2.ne
                return _wrap([
                    None if self._code_storage.is_null(i) else is_ne
                    for i in range(len(self))
                ])
            rhs_code = self._categories.index(other)
            result = []
            for i in range(len(self)):
                if self._code_storage.is_null(i):
                    result.append(None)
                else:
                    result.append(bool(op(self._code_storage[i], rhs_code)))
            return _wrap(result)

        # vs another categorical
        if isinstance(other, _Category):
            if len(self) != len(other):
                raise SerifValueError(
                    f"Length mismatch: {len(self)} != {len(other)}"
                )
            if self._categories != other._categories:
                if is_ordering:
                    raise SerifValueError(
                        "Cannot order-compare categoricals with different category lists"
                    )
                # equality/inequality across different lists → compare by label value
                result = []
                for lv, rv in zip(self._storage, other._storage):
                    if lv is None or rv is None:
                        result.append(None)
                    else:
                        result.append(bool(op(lv, rv)))
                return _wrap(result)
            # Same categories — use codes directly
            result = []
            for i in range(len(self)):
                l_null = self._code_storage.is_null(i)
                r_null = other._code_storage.is_null(i)
                if l_null or r_null:
                    result.append(None)
                else:
                    result.append(bool(op(self._code_storage[i], other._code_storage[i])))
            return _wrap(result)

        # vs plain string vector
        if isinstance(other, Vector) and other.schema() is not None and other.schema().kind == str:
            if len(self) != len(other):
                raise SerifValueError(
                    f"Length mismatch: {len(self)} != {len(other)}"
                )
            if is_ordering:
                # Build lookup once; raise if any rhs value isn't in categories
                cat_index = {c: i for i, c in enumerate(self._categories)}
                result = []
                for i, rv in enumerate(other):
                    if self._code_storage.is_null(i) or rv is None:
                        result.append(None)
                        continue
                    if rv not in cat_index:
                        raise SerifValueError(
                            f"Cannot order-compare: {rv!r} is not in the category list {self._categories}"
                        )
                    result.append(bool(op(self._code_storage[i], cat_index[rv])))
            else:
                # equality/inequality: compare by label value
                result = []
                for lv, rv in zip(self._storage, other):
                    if lv is None or rv is None:
                        result.append(None)
                    else:
                        result.append(bool(op(lv, rv)))
            return _wrap(result)

        raise SerifTypeError(
            f"Cannot compare categorical with {type(other).__name__!r}"
        )

    def __eq__(self, other):
        import operator
        return self._elementwise_compare(other, operator.eq)

    def __ne__(self, other):
        import operator
        return self._elementwise_compare(other, operator.ne)

    def __lt__(self, other):
        import operator
        return self._elementwise_compare(other, operator.lt)

    def __le__(self, other):
        import operator
        return self._elementwise_compare(other, operator.le)

    def __gt__(self, other):
        import operator
        return self._elementwise_compare(other, operator.gt)

    def __ge__(self, other):
        import operator
        return self._elementwise_compare(other, operator.ge)

    # ------------------------------------------------------------------
    # set_categories
    # ------------------------------------------------------------------

    def set_categories(self, categories):
        """
        Return a new categorical with a different category list.

        The data values are unchanged. The new list may reorder, add, or
        remove categories, subject to one constraint: any category currently
        in use (has at least one non-null value) must appear in the new list.

        Parameters
        ----------
        categories : list | tuple | Vector of str
            New ordered category list. No duplicates. No sets.

        Returns
        -------
        _Category

        Raises
        ------
        SerifValueError
            If any in-use category is absent from the new list.
        SerifTypeError
            If categories is a set/frozenset or contains non-strings.
        """
        return _Category.from_values(self._storage, categories, name=self._name)

    # ------------------------------------------------------------------
    # Sorting — respects category order
    # ------------------------------------------------------------------

    def sort_by(self, reverse=False, na_last=True):
        from .transforms import _null_sort_flag
        require_bool(reverse, "reverse")
        require_bool(na_last, "na_last")
        n = len(self)
        key_fn = lambda i: (
            _null_sort_flag(self._code_storage.is_null(i), reverse, na_last),
            self._code_storage[i] if not self._code_storage.is_null(i) else 0,
        )

        order = sorted(range(n), key=key_fn, reverse=reverse)

        new_code_storage = take_storage(self._code_storage, order)
        return _Category(new_code_storage, self._categories, name=self._name,
                            nullable=self._dtype.nullable)

    # ------------------------------------------------------------------
    # repr
    # ------------------------------------------------------------------

    def __repr__(self):
        from ..display import _printr
        return _printr(self)

    # ------------------------------------------------------------------
    # isin — works by value
    # ------------------------------------------------------------------

    def isin(self, values):
        value_set = set(values) if not isinstance(values, set) else values
        result = [False if v is None else v in value_set for v in self._storage]
        return Vector._from_iterable_known_dtype(result, Schema(bool, False))

    # ------------------------------------------------------------------
    # schema / ndims compatibility
    # ------------------------------------------------------------------

    def ndims(self):
        return 1

    def schema(self):
        return self._dtype


class _CategoryStorage:
    """
    Thin read-only adapter that decodes int codes back to strings.
    Satisfies the storage protocol expected by Vector base methods.
    """
    __slots__ = ('_codes', '_categories')

    def __init__(self, codes: ArrayStorage, categories: tuple):
        self._codes = codes
        self._categories = categories

    def __len__(self):
        return len(self._codes)

    def __getitem__(self, idx: int):
        if self._codes.is_null(idx):
            return None
        return self._categories[self._codes[idx]]

    def __iter__(self):
        cats = self._categories
        for i in range(len(self._codes)):
            if self._codes.is_null(i):
                yield None
            else:
                yield cats[self._codes[i]]

    def is_null(self, idx: int) -> bool:
        return self._codes.is_null(idx)

    def to_tuple(self) -> tuple:
        return tuple(self)

    def slice(self, slc: slice):
        return _CategoryStorage(self._codes.slice(slc), self._categories)

    def take(self, indices):
        return _CategoryStorage(self._codes.take(indices), self._categories)

    def take_pad(self, indices):
        return _CategoryStorage(
            self._codes.take_pad(indices),
            self._categories,
        )
