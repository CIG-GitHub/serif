import warnings
from collections.abc import Iterable

from .errors import SerifTypeError
from .errors import SerifValueError
from .display import _printr
from .naming import _sanitize_user_name
from ._vector import coalesce as _coalesce
from ._vector import construction as _construction
from ._vector import element_api as _element_api
from ._vector import mutation as _mutation
from ._vector import operators as _operators
from ._vector import reductions as _reductions
from ._vector import selection as _selection
from ._vector import transforms as _transforms
from ._vector.dtype import Schema
from ._vector.dtype import promote_kinds
from ._vector.storage import decimal_parameters
from ._vector.storage import storage_from_known_iterable

from datetime import date
from datetime import datetime
from itertools import chain

from typing import List

__all__ = ["Vector"]

# ============================================================
# Reverse arithmetic operation helpers
# ============================================================
# ============================================================
# Small helpers
# ============================================================

# ============================================================
# Vector construction helpers
# ============================================================

# ============================================================
# Main backend
# ============================================================


class Vector():
    """A sequence of Python values with optional type and nullability constraints.

    Parameters
    ----------
    initial : iterable, optional
        Values in position order. Equal-length Vector columns can build a Table.
    dtype : type or Schema, optional
        Infer from the values when omitted. Use Schema(int, True) to allow
        missing integers explicitly.
    name : str, optional
        Column label when used in a Table.

    Use v.schema() to inspect the inferred type and dir(v) to discover
    type-specific operations such as v.math.sqrt() or v.upper().
    Read a scalar with v[i], select with v[mask], or concatenate with v << w.

    Examples
    --------
    >>> from serif import Vector
    >>> v = Vector([2, None, 5])
    >>> list(v[v > 2])
    [5]
    >>> (len(v), v.count(), v.sum())
    (3, 2, 7)
    """
    _dtype = None  # Schema instance (private)
    _storage = None
    _name = None
    _ndims = 1     # Class-level constant; Table overrides with 2
    # Mutation doctrine: read through the column, write through the table.
    # _owner is None for a standalone value, a weak reference to the owning
    # Table for a read-only column, an active edit token inside batch(), or
    # FROZEN after freeze(). Standalone vectors use rebuild-on-write; only
    # the active token licenses raw in-place writes.
    _owner = None
    
    def schema(self):
        """Return the Schema or None if untyped. Inspect table columns individually."""
        return self._dtype

    def _column_type(self):
        """Family, nullability, decimal parameters and ordered categories."""
        schema = self._dtype
        if schema is None:
            return 'untyped', False, None, None
        return schema.kind.__name__, schema.nullable, decimal_parameters(self._storage), None


    def __new__(cls, initial=(), dtype=None, name=None, **kwargs):
        """Choose the concrete Vector type or construct a Table from columns."""
        return _construction.new(
            cls,
            initial=initial,
            dtype=dtype,
            name=name,
            **kwargs,
        )



    def __init__(self, initial=(), dtype=None, name=None, **kwargs):
        """Initialize values, optional schema and name. See Vector for examples."""
        return _construction.initialize(
            self,
            initial=initial,
            dtype=dtype,
            name=name,
            **kwargs,
        )


    def _clone(self, new_storage, dtype=..., name=...):
        """Clone with known storage, preserving subtype and schema by default."""
        return _construction.clone(
            self,
            new_storage,
            dtype=dtype,
            name=name,
        )


    @classmethod
    def _from_storage(cls, storage, dtype, name=None):
        """Create a Vector from fully known, pre-built storage."""
        return _construction.from_storage(
            cls,
            storage,
            dtype,
            name=name,
        )


    @classmethod
    def _from_iterable_known_dtype(cls, iterable, dtype, *, name=None):
        """Build from an iterable without repeating known-dtype inference."""
        return _construction.from_iterable_known_dtype(
            cls,
            iterable,
            dtype,
            name=name,
        )


    @classmethod
    def _from_iterable_known_kind(cls, iterable, kind, *, name=None):
        """Build final storage for a known kind and derive its nullability."""
        return _construction.from_iterable_known_kind(
            cls,
            iterable,
            kind,
            name=name,
        )



    @property
    def shape(self):
        """Return the one-dimensional shape (length,), including (0,) when empty."""
        return (len(self),)

    @property
    def vector_name(self):
        """Get the name of this vector.

        Named `vector_name`, not `name`, so that a column literally called
        'name' — the single most common column name — is NOT shadowed by this
        property on a Table. See Table.table_name for the table-level counterpart.
        """
        return self._name

    @vector_name.setter
    def vector_name(self, new_name):
        """Set the name of this vector."""
        _mutation.require_mutable_metadata(self)
        if new_name == self._name:
            return
        self._name = new_name
        _mutation.metadata_changed(self)

    @classmethod
    def filled(cls, value, length, typesafe=False):
        """Create a vector containing length copies of value."""
        return _construction.filled(
            cls,
            value,
            length,
            typesafe=typesafe,
        )



    def freeze(self):
        """Permanently forbid in-place changes and return self.

        For handing a value to code that must not change it. Every
        in-place write or rename afterwards raises; there is no unfreeze.
        Anything derived (copies, slices, results) is a new, unfrozen
        object, so `v.copy()` is the way to get a private mutable version.
        """
        return _mutation.freeze(self)

    @property
    def frozen(self):
        """True after freeze(), or for a column of a frozen Table."""
        return _mutation.is_frozen(self)

    def copy(self, new_values=None, name=...):
        """Return an independent copy, retaining the name unless overridden.

        Pass name=None to clear the label. With new_values omitted, the copy
        can share storage until an edit. A frozen source gives a mutable copy.
        """
        return _construction.copy(
            self,
            new_values=new_values,
            name=name,
        )

    def to_object(self):
        """
        Convert this vector to object dtype, allowing mixed types.
        
        Returns a new Vector with dtype=object containing the same values.
        Useful when you need to assign values of different types to a vector.
        
        Example:
            a = Vector([1, 2, 3, 4])   # int vector
            a = a.to_object()            # now object vector
            a[2] = "ryan"                # allowed - can mix types
        """
        return _transforms.to_object(self)


    def alias(self, new_name):
        """Rename this Vector or Table in place and return it for chaining.

        Use v.copy().alias("x") to preserve the original name. Read-only
        columns and frozen objects reject renaming.
        """
        _mutation.require_mutable_metadata(self)
        if new_name == self._name:
            return self
        self._name = new_name
        _mutation.metadata_changed(self)
        return self

    def __repr__(self):
        """Return a preview of values, length and type."""
        return(_printr(self))

    def cast(self, target_type):
        """Return a new Vector converting known values to target_type and preserving None."""
        return _transforms.cast(self, target_type)


    def fillna(self, value):
        """Return a new Vector replacing each None with value.

        Use coalesce() for position-specific replacements from another Vector.

        Examples
        --------
        >>> from serif import Vector
        >>> list(Vector([2, None]).fillna(0))
        [2, 0]
        """
        return _transforms.fillna(self, value)


    def coalesce(self, *others):
        """Return the first known value per position across equal-length Vectors."""
        return _coalesce.coalesce(self, *others)


    def dropna(self):
        """Return a new Vector containing only known values in input order.

        Examples
        --------
        >>> from serif import Vector
        >>> list(Vector([1, None, 3]).dropna())
        [1, 3]
        """
        return _transforms.dropna(self)


    def is_na(self):
        """Return a Boolean Vector marking positions containing None.

        Examples
        --------
        >>> from serif import Vector
        >>> list(Vector([1, None, 3]).is_na())
        [False, True, False]
        """
        return _transforms.is_na(self)

    def is_in(self, members):
        """
        Element-wise membership: True where the element equals any member.

        Membership is Python ``==`` — ``Vector([1, 2]).is_in([2.0])`` is
        ``[False, True]``, because ``2 == 2.0``. ``None`` among the
        members names absence itself (docs/null-semantics.md): null
        positions match and the mask is total —
        ``v.is_in([1, None])`` is ``v.is_in([1]) | v.is_na()``. Without
        it, null positions yield null: unknown in, unknown out. Members
        whose type can never equal this vector's dtype warn — they match
        nothing, and a dead member is usually a typo'd group.
        """
        return _transforms.is_in(self, members)


    def is_type(self, types):
        """Test each value with isinstance, including None.

        Pass a type or tuple of types. Use type(None) to match missing values.

        Examples
        --------
        >>> from serif import Vector
        >>> list(Vector([1, None, 3]).is_type((int, float)))
        [True, False, True]
        """
        return _transforms.is_type(self, types)


    def __iter__(self):
        """Yield Python values in position order, including None."""
        return iter(self._storage)

    def __len__(self):
        """Count positions including None. Use count() for known values."""
        return len(self._storage)

    def __getitem__(self, key):
        """Get a scalar, slice, mask selection, or positional selection."""
        return _selection.getitem(self, key)



    def __setitem__(self, key, value):
        """Assign through a mutable Vector using copy-on-write semantics."""
        return _mutation.setitem(self, key, value)


    def _setitem_impl(self, key, value):
        """Plan, validate, and apply an assignment.

        Table batch and owner-write paths call this hook after establishing
        their own ownership boundary.
        """
        return _mutation.setitem_impl(self, key, value)

    def _elementwise_compare(self, other, op):
        return _operators.elementwise_compare(self, other, op)

    def __eq__(self, other):
        """Compare self == other elementwise. Missing inputs yield None."""
        return _operators.eq(self, other)

    def __ge__(self, other):
        """Compare self >= other elementwise. Missing inputs yield None."""
        return _operators.ge(self, other)

    def __gt__(self, other):
        """Compare self > other elementwise. Missing inputs yield None."""
        return _operators.gt(self, other)

    def __le__(self, other):
        """Compare self <= other elementwise. Missing inputs yield None."""
        return _operators.le(self, other)

    def __lt__(self, other):
        """Compare self < other elementwise. Missing inputs yield None."""
        return _operators.lt(self, other)

    def __ne__(self, other):
        """Compare self != other elementwise. Missing inputs yield None."""
        return _operators.ne(self, other)

    def __and__(self, other):
        """Return self & other element by element."""
        return _operators.bit_and(self, other)

    def __or__(self, other):
        """Return self | other element by element."""
        return _operators.bit_or(self, other)

    def __xor__(self, other):
        """Return self ^ other element by element."""
        return _operators.bit_xor(self, other)

    def __rand__(self, other):
        """Return other & self element by element."""
        return self.__and__(other)

    def __ror__(self, other):
        """Return other | self element by element."""
        return self.__or__(other)

    def __rxor__(self, other):
        """Return other ^ self element by element."""
        return self.__xor__(other)

    def __add__(self, other):
        """Return self + other element by element."""
        return _operators.add(self, other)

    def __mul__(self, other):
        """Return self * other element by element."""
        return _operators.mul(self, other)

    def __sub__(self, other):
        """Return self - other element by element."""
        return _operators.sub(self, other)

    def __neg__(self):
        """Return -self element by element."""
        return _operators.neg(self)

    def __pos__(self):
        """Return +self element by element."""
        return _operators.pos(self)

    def __abs__(self):
        """Return abs(self) element by element."""
        return _operators.abs(self)

    def __invert__(self):
        """Return ~self element by element."""
        return _operators.invert(self)

    def __truediv__(self, other):
        """Return self / other element by element."""
        return _operators.truediv(self, other)

    def __floordiv__(self, other):
        """Return self // other element by element."""
        return _operators.floordiv(self, other)

    def __mod__(self, other):
        """Return self % other element by element."""
        return _operators.mod(self, other)

    def __pow__(self, other):
        """Return self ** other element by element."""
        return _operators.pow(self, other)

    def __radd__(self, other):
        """Return other + self element by element."""
        return _operators.radd(self, other)

    def __rmul__(self, other):
        """Return other * self element by element."""
        return self.__mul__(other)

    def __rsub__(self, other):
        """Return other - self element by element."""
        return _operators.rsub(self, other)

    def __rtruediv__(self, other):
        """Return other / self element by element."""
        return _operators.rtruediv(self, other)

    def __rfloordiv__(self, other):
        """Return other // self element by element."""
        return _operators.rfloordiv(self, other)

    def __rmod__(self, other):
        """Return other % self element by element."""
        return _operators.rmod(self, other)

    def __rpow__(self, other):
        """Return other ** self element by element."""
        return _operators.rpow(self, other)




    def _promote(self, new_dtype):
        """ Check if a vector can change data type (int -> float, float -> complex) """
        # Handle both Python types and DataType instances
        if isinstance(new_dtype, Schema):
            target_kind = new_dtype.kind
        elif isinstance(new_dtype, type):
            # Python type like int, float
            target_kind = new_dtype
        else:
            raise SerifTypeError(f"new_dtype must be a Schema instance or Python type, not {type(new_dtype).__name__}")
            
        # Already the target type
        if self._dtype.kind is target_kind:
            return
        
        # Allow numeric promotions: int -> float, float -> complex
        if (
            (target_kind is float and self._dtype.kind is int)
            or (target_kind is complex and self._dtype.kind in (int, float))
        ):
            self._storage = storage_from_known_iterable(self._storage, target_kind)
            self._dtype = Schema(target_kind, self._dtype.nullable)
        elif target_kind is datetime and self._dtype.kind is date:
            values = (
                datetime.combine(x, datetime.min.time())
                if x is not None else None
                for x in self._storage
            )
            self._storage = storage_from_known_iterable(values, target_kind)
            self._dtype = Schema(datetime, self._dtype.nullable)
        else:
            # For backwards compat, raise error if trying invalid promotion
            raise SerifTypeError(f'Cannot convert Vector from {self._dtype.kind.__name__} to {target_kind.__name__}.')
        self.__class__ = _construction._pick_target_class(self._dtype)
        return

    def ndims(self):
        """Return 1 for a Vector and 2 for a Table."""
        return self._ndims

    """
    Recursive Vector Operations
    """
    def max(self):
        """Return the maximum of known values, or None if there are none.

        A Table returns a Vector with one result per column.
        """
        return _reductions.max(self)

    def min(self):
        """Return the minimum of known values, or None if there are none.

        A Table returns a Vector with one result per column.
        """
        return _reductions.min(self)

    def first(self):
        """
        First element by position. Returns None if empty.

        Positional, NOT null-skipping: a leading None yields None (use
        .dropna().first() to skip nulls). On a 2-D block, returns the first
        element of each column (the first row). For an ordered pick, sort first:
        t.sort_by('date').first().
        """
        return _reductions.first(self)

    def last(self):
        """Return the final value per column, including None. Empty inputs give None."""
        return _reductions.last(self)

    def sum(self):
        """Sum known numbers, returning zero for an empty sum.

        A Table returns a Vector of column sums. Floating-point rounding can
        vary by backend. Use v.math.fsum() for high-accuracy summation.
        """
        return _reductions.sum(self)

    def constant(self, value, *, dtype=None, nullable=None):
        """Return a reduction that emits one fixed value per group.

        The receiver provides the fluent Serif surface; its values are not
        inspected. ``dtype`` may be a Python type or Schema. When ``nullable``
        is omitted, None makes the result nullable and other values do not.
        """
        return _reductions.constant(
            self,
            value,
            dtype=dtype,
            nullable=nullable,
        )

    def all(self, warn_on_empty=True):
        """
        True if every known value is truthy. Nulls are skipped, as in sum().

        With no known values (empty or all null), returns True, as Python's
        all([]) does, and warns SerifEmptyReductionWarning. Pass
        warn_on_empty=False to silence the warning. For the strict reading,
        where a null counts against the verdict, use v.fillna(False).all().
        """
        return _reductions.all(self, warn_on_empty=warn_on_empty)

    def any(self, warn_on_empty=True):
        """
        True if any known value is truthy. Nulls are skipped, as in sum().

        With no known values (empty or all null), returns False, as Python's
        any([]) does, and warns SerifEmptyReductionWarning. Pass
        warn_on_empty=False to silence the warning.
        """
        return _reductions.any(self, warn_on_empty=warn_on_empty)

    def mean(self):
        """Return the arithmetic mean of known values, or None if there are none.

        A Table returns a Vector with one result per column.
        """
        return _reductions.mean(self)

    def stdev(self, population=False):
        """Return the sample standard deviation of known values.

        Use population=True for the population formula. Fewer than two known
        values give None. A Table returns a Vector of column results.
        """
        return _reductions.stdev(self, population=population)

    def count(self):
        """Count known values. A Table returns one count per column as a Vector."""
        return _reductions.count(self)

    def unique(self):
        """Return the first occurrence of each distinct value in input order."""
        return _transforms.unique(self)


    def sort_by(self, reverse=False, na_last=True):
        """
        Stable sort. Returns a new Vector.

        Parameters
        ----------
        reverse : bool
            Sort in descending order if True
        na_last : bool
            If True, None sorts after all valid values.
            If False, None sorts before all valid values.

        Returns
        -------
        Vector
            Sorted vector with same dtype
        """
        return _transforms.sort_by(
            self,
            reverse=reverse,
            na_last=na_last,
        )



    def _check_duplicate(self, other):
        if id(self) == id(other):
            return self.copy()
        return other


    def __matmul__(self, other):
        """Return the dot product of two Vectors or a matrix product with a Table."""
        other = self._check_duplicate(other)
        
        # === CASE 1: SELF IS MATRIX (2D) ===
        if self.ndims() == 2:
            
            # 1a. Matrix @ Matrix
            # Recursive: This Matrix @ Each Column of Other
            if hasattr(other, 'cols') and other.ndims() == 2:
                # Returns a tuple of vectors, wrapped in a new Vector (which becomes Table)
                result = self.copy(tuple(self @ col for col in other.cols()))
                result._name = None
                return result

            # 1b. Matrix @ Vector
            # The "Trick": Linear Combination of Columns
            # Result = sum(Column_i * Scalar_i)
            if isinstance(other, Vector):
                cols = self.cols() 
                
                if len(cols) != len(other):
                        raise SerifValueError(f"Dim mismatch: Matrix cols {len(cols)} != Vector len {len(other)}")
                
                # OPTIMIZATION: Access other._storage directly to avoid index overhead in loop
                scalars = other._storage
                
                if not cols:
                    return Vector([])

                # Start accumulator with first term (Col_0 * Scalar_0)
                acc = cols[0] * scalars[0]
                
                # Add remaining terms
                for i in range(1, len(cols)):
                    acc = acc + (cols[i] * scalars[i])
                
                return acc

        # === CASE 2: SELF IS VECTOR (1D) ===
        
        # 2a. Vector @ Matrix
        # Broadcast self against columns of matrix
        if hasattr(other, 'cols') and other.ndims() == 2:
                return Vector(tuple(self @ col for col in other.cols()))

        # 2b. Vector @ Vector (Dot Product)
        # Standard sum of products
        if len(self) != len(other):
            raise SerifValueError(f"Length mismatch: {len(self)} != {len(other)}")
        return sum(x*y for x, y in zip(self._storage, other._storage, strict=True))

    def __rmatmul__(self, other):
        """Evaluate other @ self with the operands in their original order."""
        other = self._check_duplicate(other)
        if len(self.shape) > 1:
            return Vector(tuple(x @ other for x in self.cols()))
        if len(self) != len(other):
            raise SerifValueError(f"Length mismatch: {len(self)} != {len(other)}")
        return sum(x*y for x, y in zip(self._storage, other._storage, strict=True))


    def __bool__(self):
        """
        Raises an error because using a vector in a boolean context is ambiguous.
        
        Users often mistakenly use 'if vec' when they mean 'if vec.any()' or 'if vec.all()'.
        Use len(vec) > 0 to check for emptiness.
        """
        raise SerifTypeError(
            "Vector cannot be used in a boolean context (e.g., 'if vector:'). "
            "Use .any() or .all() for element-wise checks, or len(vector) > 0 to check for emptiness."
        )


    def __lshift__(self, other):
        """Return a new Vector with other appended. Use bit_lshift() to shift bits."""
        if self._dtype is not None and self._dtype.kind in (bool, int) and isinstance(other, int):
            warnings.warn("The behavior of >> and << have been overridden for concatenation. Use .bit_lshift()/.bit_rshift() to shift bits.")

        nullable = self._dtype.nullable if self._dtype is not None else True

        def concatenate(values, declared_nullable=nullable):
            kind = self._dtype.kind if self._dtype is not None else None
            storage = storage_from_known_iterable(values, kind)
            if self._dtype is None:
                return self._clone(storage)
            result_dtype = Schema(
                self._dtype.kind,
                declared_nullable or any(value is None for value in storage),
            )
            return self._clone(storage, dtype=result_dtype)

        if isinstance(other, Vector):
            right_schema = other.schema()
            # A schema-less empty vector contributes no values and therefore
            # cannot contradict the known schema on the other side. Resolve
            # the result from that known side instead of re-inferring from an
            # empty iterator, which would erase the dtype. Keep the left-hand
            # name because row concatenation is left-schema-aligned.
            if other.ndims() == 1:
                if (
                    self._dtype is None
                    and len(self) == 0
                    and right_schema is not None
                ):
                    return other.copy(name=self._name)
                if right_schema is None and len(other) == 0:
                    return self.copy()
            if self._dtype is None or right_schema is None:
                return Vector(
                    chain(self._storage, other._storage),
                    name=self._name,
                )
            if self._dtype.kind is not right_schema.kind:
                result_kind = promote_kinds(
                    self._dtype.kind,
                    right_schema.kind,
                ) or object
                return Vector._from_iterable_known_dtype(
                    chain(self._storage, other._storage),
                    Schema(
                        result_kind,
                        self._dtype.nullable or right_schema.nullable,
                    ),
                    name=self._name,
                )
            return concatenate(
                chain(self._storage, other._storage),
                nullable or right_schema.nullable,
            )
        if other is None:
            return concatenate(chain(self._storage, (None,)))
        if isinstance(other, Iterable) and not isinstance(
            other,
            (str, bytes, bytearray),
        ):
            right = Vector(other)
        else:
            right = Vector((other,))
        if len(right) == 0:
            return self.copy()
        return self << right


    def __rshift__(self, other):
        """Combine columns into a new Table. Use bit_rshift() to shift bits."""
        from ._table import columns as _table_columns
        return _table_columns.compose_vector(self, other)

    def __rlshift__(self, other):
        """Concatenate other before this Vector."""
        # Convert other to Vector and concatenate with self
        if isinstance(other, Iterable) and not isinstance(other, (str, bytes, bytearray)):
            return Vector(chain(other, self._storage))
        # Scalar case: [other] + self
        return Vector(chain((other,), self._storage))

    def __rrshift__(self, other):
        """Build a Table with the columns of other before this Vector."""
        # Convert other to Vector and combine column-wise
        if isinstance(other, Iterable) and not isinstance(other, (str, bytes, bytearray)):
            return Vector((Vector(tuple(other)), self))
        # Scalar case: create a single-element vector for other
        return Vector((Vector((other,)), self))

    
    def bit_lshift(self, other):
        """
        Bitwise left shift (<<).
        Explicit method since '<<' operator is used for concatenation.
        """
        return _operators.bit_lshift(self, other)

    def bit_rshift(self, other):
        """
        Bitwise right shift (>>).
        Explicit method since '>>' operator is used for column addition.
        """
        return _operators.bit_rshift(self, other)


    def __getattr__(self, name):
        """Resolve only explicitly registered capabilities for this dtype."""
        return _element_api.resolve_capability(self, name)


    def __dir__(self):
        """Include the curated capabilities for this Vector's dtype."""
        return sorted(
            set(object.__dir__(self))
            | _element_api.capability_names(self)
        )
