"""
Storage backends for Vector data.

The storage protocol
--------------------
A storage backend must provide:

    __len__()          — element count
    __getitem__(idx)   — value at idx, None if null (int index only)
    __iter__()         — yields values, None at null positions
    is_null(idx)       — True if the element at idx is null
    slice(slc)         — new storage covering the slice
    take(indices)      — new storage gathering the given positions, in order
    to_tuple()         — materialize as a tuple (None at null positions)

Published storage is read-only outside a batch. An ordinary write can
stage validated updates on a private_copy() and publish the new storage
only after write_inplace() succeeds. A batch detaches buffers on entry
and can reuse them across writes. Unsupported updates or storage backends
fall back to rebuilding from values.

Base-class code (Vector and friends) must go through this protocol.
Reaching into a backend's internals (_data, _mask, _buf, _offsets) is
allowed ONLY behind an isinstance() check of the concrete class — a bare
`storage._data` in generic code is a bug waiting for the next backend.
"""

from __future__ import annotations
import warnings
from array import array
from datetime import date
from datetime import datetime
from datetime import timedelta
from itertools import chain
from itertools import repeat
from typing import Any
from typing import Iterator
from collections.abc import Iterable
from .dtype import exact_numeric_promotion
from .nullable import BitMask
from .nullable import _BitMaskBuilder


def private_storage(storage):
    """Detach buffers capable of in-place batch writes. Immutable storage can share."""
    private = getattr(storage, "private_copy", None)
    return private() if private is not None else storage


def tick_pair(left, right):
    """Tick views for two same-kind native columns, or None."""
    if (isinstance(left, _TemporalStorage)
            and type(left) is type(right)):
        return left.tick_view(), right.tick_view()
    return None


def decimal_parameters(storage):
    """Return precision and scale when fixed by the backing storage."""
    if isinstance(storage, DecimalStorage):
        return storage._precision, storage._scale
    return None


def row_backing(storage, *, snapshot):
    """Share immutable data and detach writable batch buffers once per iterator."""
    if snapshot:
        storage = private_storage(storage)
    if isinstance(storage, ArrayStorage) and storage._mask is None:
        return storage._data
    if isinstance(storage, TupleStorage):
        return storage.to_tuple()
    # Decode nullable and encoded cells only when a row actually reads them.
    return storage


class ArrayStorage:
    """
    Contiguous numeric storage using array.array.

    None cannot live in array.array, so nulls are tracked with a separate
    BitMask (1=valid, 0=null). mask=None means no nulls present.
    Let array.array raise on bad typecodes or overflow — not duplicated here.
    """

    __slots__ = ('_data', '_mask')

    def __init__(self, data: array, mask: BitMask | None = None):
        self._data = data
        self._mask = mask

    @classmethod
    def from_iterable(cls, values: Iterable[Any], typecode: str, nullable: bool) -> ArrayStorage:
        data = array(typecode)
        validity = _BitMaskBuilder()
        for val in values:
            is_null = val is None
            if typecode == 'd' and isinstance(val, int):
                val = exact_numeric_promotion(val, float)
            data.append(0 if is_null else val)
            validity.append(is_null)
        return cls(data, validity.finish())

    def __len__(self) -> int:
        return len(self._data)

    def __getitem__(self, idx: int) -> Any:
        if self._mask is not None and self._mask.is_null(idx):
            return None
        return self._data[idx]

    def __iter__(self) -> Iterator[Any]:
        if self._mask is not None:
            for i in range(len(self._data)):
                yield None if self._mask.is_null(i) else self._data[i]
        else:
            yield from self._data

    def is_null(self, idx: int) -> bool:
        return self._mask is not None and self._mask.is_null(idx)

    def slice(self, slc: slice) -> ArrayStorage:
        new_data = self._data[slc]
        new_mask = self._mask[slc] if self._mask is not None else None
        return ArrayStorage(new_data, new_mask)

    def take(self, indices) -> ArrayStorage:
        data = self._data
        mask = self._mask
        new_data = array(data.typecode)
        validity = _BitMaskBuilder()
        for i in indices:
            new_data.append(data[i])
            validity.append(mask is not None and mask.is_null(i))
        return ArrayStorage(new_data, validity.finish())

    def take_pad(self, indices) -> ArrayStorage:
        """Gather positions, treating negative indices as null padding."""
        data = self._data
        mask = self._mask
        new_data = array(data.typecode)
        validity = _BitMaskBuilder()
        for i in indices:
            if i < 0:
                new_data.append(0)
                validity.append(True)
            else:
                new_data.append(data[i])
                validity.append(mask is not None and mask.is_null(i))
        return ArrayStorage(new_data, validity.finish())

    def to_tuple(self) -> tuple:
        return tuple(self)

    def private_copy(self) -> ArrayStorage:
        """Same values, freshly-owned buffers — the un-sharing step of
        batch(): raw writes may then land here without being visible to
        any other holder of the original storage."""
        mask = (BitMask(bytearray(self._mask._buf), len(self._mask))
                if self._mask is not None else None)
        return ArrayStorage(array(self._data.typecode, self._data), mask)

    def write_inplace(self, updates) -> bool:
        """Apply [(idx, value)] point writes directly into the buffer.

        Legal only on a privately-owned storage (see private_copy). Values
        are already schema-validated by Vector.__setitem__; this checks
        only what the BUFFER can hold, and returns False to DECLINE
        anything else (unsupported typecode, int outside int64) — the
        rebuild path then applies the same updates, including its
        OverflowError degradation to TupleStorage. All-or-nothing: the
        pre-check runs before the first write.
        """
        tc = self._data.typecode
        if tc == 'q':
            def fits(v):
                return isinstance(v, int) and -2**63 <= v < 2**63
        elif tc == 'd':
            def fits(v):
                return isinstance(v, (int, float))
        else:
            return False
        if any(v is not None and not fits(v) for _, v in updates):
            return False

        mask = self._mask
        if mask is None and any(v is None for _, v in updates):
            mask = BitMask.from_size(len(self._data))
            self._mask = mask
        data = self._data
        for idx, v in updates:
            if v is None:
                data[idx] = 0          # sentinel — position is masked
                mask.set_null(idx)
            else:
                data[idx] = v
                if mask is not None:
                    mask.set_valid(idx)
        return True


class TupleStorage:
    """
    General-purpose storage using a Python tuple.

    None is stored inline — tuples hold anything, no sentinel or mask needed.
    """

    __slots__ = ('_data',)

    def __init__(self, data: tuple):
        self._data = data

    @classmethod
    def from_iterable(cls, values: Iterable[Any], nullable: bool = False) -> TupleStorage:
        if isinstance(values, tuple):
            return cls(values)
        return cls(tuple(values))

    def __len__(self) -> int:
        return len(self._data)

    def __getitem__(self, idx: int) -> Any:
        return self._data[idx]

    def __iter__(self) -> Iterator[Any]:
        return iter(self._data)

    def is_null(self, idx: int) -> bool:
        return self._data[idx] is None

    def slice(self, slc: slice) -> TupleStorage:
        return TupleStorage(self._data[slc])

    def take(self, indices) -> TupleStorage:
        return TupleStorage(tuple(self._data[i] for i in indices))

    def take_pad(self, indices) -> TupleStorage:
        """Gather positions, treating negative indices as null padding."""
        return TupleStorage(tuple(
            None if i < 0 else self._data[i]
            for i in indices
        ))

    def __bool__(self) -> bool:
        return len(self._data) > 0

    def to_tuple(self) -> tuple:
        return self._data


# ---------------------------------------------------------------------------
# BoolStorage — byte-packed boolean buffer
# ---------------------------------------------------------------------------

class BoolStorage:
    """
    Byte-packed boolean storage: one 0/1 byte per element in a bytearray,
    nulls tracked with a separate BitMask (same split as ArrayStorage).

    Why one BYTE per element, not one bit (Arrow) or a tuple of pointers
    (the previous backend):
    - vs tuple: ~8 bytes of pointer per element down to 1 — and a plain
      byte index in pure Python instead of a pointer chase. bytearray is
      the stdlib's numpy.
    - vs bit-packed: pure-Python bit twiddling per access is SLOWER than
      the tuple it would replace; a zero-dependency library must not make
      its own fallback path worse. numpy views a bytearray zero-copy
      (frombuffer, dtype=bool); bit-packing would force an unpack copy
      per operation instead.
    - I/O: Arrow and Parquet BOOLEAN are bit-packed, so the boundary pays
      one pack/unpack pass — the same toll the decimal byte-swap already
      pays, and numpy collapses it to a single C call (packbits/unpackbits).

    __getitem__ surfaces real Python bools (python in → python out).
    """

    __slots__ = ('_data', '_mask', '_selected_count')

    def __init__(self, data: bytearray, mask: BitMask | None = None):
        # Immutable storage is shared by deferred masks. Edits replace it.
        self._selected_count = None
        self._data = data
        self._mask = mask

    @classmethod
    def from_iterable(cls, values: Iterable[Any], nullable: bool = False) -> BoolStorage:
        data = bytearray()
        validity = _BitMaskBuilder()
        for val in values:
            is_null = val is None
            data.append(0 if is_null else (1 if val else 0))
            validity.append(is_null)
        return cls(data, validity.finish())

    @classmethod
    def from_raw(cls, data: bytearray, mask: BitMask | None = None) -> BoolStorage:
        """Wrap a pre-built 0/1 bytearray with zero copying (I/O fast paths)."""
        return cls(data, mask)

    def __len__(self) -> int:
        return len(self._data)

    def __bool__(self) -> bool:
        return len(self._data) > 0

    def __getitem__(self, idx: int) -> Any:
        if self._mask is not None and self._mask.is_null(idx):
            return None
        return bool(self._data[idx])

    def __iter__(self) -> Iterator[Any]:
        if self._mask is not None:
            for i in range(len(self._data)):
                yield None if self._mask.is_null(i) else bool(self._data[i])
        else:
            for b in self._data:
                yield bool(b)

    def is_null(self, idx: int) -> bool:
        return self._mask is not None and self._mask.is_null(idx)

    def slice(self, slc: slice) -> BoolStorage:
        new_data = self._data[slc]
        new_mask = self._mask[slc] if self._mask is not None else None
        return BoolStorage(new_data, new_mask)

    def take(self, indices) -> BoolStorage:
        data = self._data
        mask = self._mask
        new_data = bytearray()
        validity = _BitMaskBuilder()
        for i in indices:
            new_data.append(data[i])
            validity.append(mask is not None and mask.is_null(i))
        return BoolStorage(new_data, validity.finish())

    def take_pad(self, indices) -> BoolStorage:
        """Gather positions, treating negative indices as null padding."""
        data = self._data
        mask = self._mask
        new_data = bytearray()
        validity = _BitMaskBuilder()
        for i in indices:
            if i < 0:
                new_data.append(0)
                validity.append(True)
            else:
                new_data.append(data[i])
                validity.append(mask is not None and mask.is_null(i))
        return BoolStorage(new_data, validity.finish())

    def to_tuple(self) -> tuple:
        return tuple(self)

    def private_copy(self) -> BoolStorage:
        """Same values, freshly-owned buffers (see ArrayStorage.private_copy)."""
        mask = (BitMask(bytearray(self._mask._buf), len(self._mask))
                if self._mask is not None else None)
        return BoolStorage(bytearray(self._data), mask)

    def write_inplace(self, updates) -> bool:
        """Point writes into the 0/1 byte buffer (see ArrayStorage.write_inplace)."""
        self._selected_count = None
        if any(v is not None and not isinstance(v, bool) for _, v in updates):
            return False
        mask = self._mask
        if mask is None and any(v is None for _, v in updates):
            mask = BitMask.from_size(len(self._data))
            self._mask = mask
        data = self._data
        for idx, v in updates:
            if v is None:
                data[idx] = 0          # sentinel — position is masked
                mask.set_null(idx)
            else:
                data[idx] = 1 if v else 0
                if mask is not None:
                    mask.set_valid(idx)
        return True


# ---------------------------------------------------------------------------
# StringStorage — Arrow-style contiguous UTF-8 string buffer
# ---------------------------------------------------------------------------

class StringStorage:
    """
    Contiguous UTF-8 string storage: one bytes buffer + uint32 offsets array.

    Layout
    ------
    _buf:     bytes          — all string data concatenated (UTF-8)
    _offsets: array('I')    — length n+1; string i lives at buf[off[i]:off[i+1]]
    _mask:    BitMask|None — null flags (1=valid, 0=null per new convention)

    Accessing string i:  buf[offsets[i]:offsets[i+1]].decode('utf-8')

    Benefits over TupleStorage for string columns
    ---------------------------------------------
    - Construction: UTF-8 bytes and uint32 offsets append directly to their
      final-form builders instead of accumulating per-value Python objects.
    - Memory: ~4 bytes/string (offset) + raw UTF-8 bytes vs ~57 bytes/string
      Python str object overhead.
    - Parquet integration: raw BYTE_ARRAY bytes slot directly into _buf;
      decode is deferred until a value is actually accessed.
    - Multi-byte / emoji / non-ASCII: fully handled — offsets are byte positions,
      bytes.decode('utf-8') handles all of UTF-8 correctly.

    Limit: total buffer size must fit in uint32 (~4 GB per column).
    """

    __slots__ = ('_buf', '_offsets', '_mask')

    def __init__(self, buf: bytes, offsets: array, mask: BitMask | None = None):
        self._buf     = buf
        self._offsets = offsets  # array('I'), length = n+1
        self._mask    = mask

    # ------------------------------------------------------------------
    # Construction
    # ------------------------------------------------------------------

    @classmethod
    def from_iterable(cls, values: Iterable[Any]) -> StringStorage:
        """
        Build from any iterable of str | None values.
        One pass: encodes and concatenates all strings, builds offset array.
        """
        buf = bytearray()
        offsets = array('I', [0])
        validity = _BitMaskBuilder()

        for val in values:
            is_null = val is None
            if not is_null:
                buf.extend(val.encode('utf-8'))
            offsets.append(len(buf))
            validity.append(is_null)

        # Construction owns the bytearray. Freeze it once so the storage
        # retains its immutable-buffer contract and Arrow can wrap it directly.
        return cls(bytes(buf), offsets, validity.finish())

    @classmethod
    def from_raw(cls, buf: bytes, offsets: array,
                 mask: BitMask | None = None) -> StringStorage:
        """
        Wrap pre-built components with zero copying.
        Used by the Parquet reader which builds _buf directly from page bytes.
        offsets must already be an array('I') of length n+1.
        """
        return cls(buf, offsets, mask)

    # ------------------------------------------------------------------
    # Core interface (matches ArrayStorage / TupleStorage)
    # ------------------------------------------------------------------

    def __len__(self) -> int:
        return len(self._offsets) - 1

    def __bool__(self) -> bool:
        return len(self._offsets) > 1

    def __getitem__(self, idx: int) -> Any:
        # Normalize negative indices: offsets[idx]:offsets[idx+1] straddles the
        # buffer ends for idx=-1 and would silently return ''.
        n = len(self._offsets) - 1
        if idx < 0:
            idx += n
        if not 0 <= idx < n:
            raise IndexError('string index out of range')
        if self._mask is not None and self._mask.is_null(idx):
            return None
        return self._buf[self._offsets[idx]:self._offsets[idx + 1]].decode('utf-8')

    def __iter__(self) -> Iterator[Any]:
        buf     = self._buf
        offsets = self._offsets
        mask    = self._mask
        for i in range(len(offsets) - 1):
            if mask is not None and mask.is_null(i):
                yield None
            else:
                yield buf[offsets[i]:offsets[i + 1]].decode('utf-8')

    def is_null(self, idx: int) -> bool:
        return self._mask is not None and self._mask.is_null(idx)

    def slice(self, slc: slice) -> StringStorage:
        """Return a new StringStorage covering the slice."""
        return self.take(range(len(self))[slc])

    def take(self, indices) -> StringStorage:
        """Gather the given positions into a new StringStorage.

        Copies raw byte chunks between buffers — no decode/encode round-trip.
        """
        buf = self._buf
        offsets = self._offsets
        mask = self._mask
        length = len(self)
        new_buf = bytearray()
        new_offsets = array('I', [0])
        validity = _BitMaskBuilder()

        for i in indices:
            if i < 0:
                i += length
            if not 0 <= i < length:
                raise IndexError('string index out of range')
            is_null = mask is not None and mask.is_null(i)
            if not is_null:
                new_buf.extend(buf[offsets[i]:offsets[i + 1]])
            new_offsets.append(len(new_buf))
            validity.append(is_null)

        return StringStorage(
            bytes(new_buf), new_offsets, validity.finish())

    def take_pad(self, indices) -> StringStorage:
        """Gather positions, treating negative indices as null padding."""
        buf = self._buf
        offsets = self._offsets
        mask = self._mask
        length = len(self)
        new_buf = bytearray()
        new_offsets = array('I', [0])
        validity = _BitMaskBuilder()

        for i in indices:
            if i < 0:
                is_null = True
            else:
                if not 0 <= i < length:
                    raise IndexError('string index out of range')
                is_null = mask is not None and mask.is_null(i)
                if not is_null:
                    new_buf.extend(buf[offsets[i]:offsets[i + 1]])
            new_offsets.append(len(new_buf))
            validity.append(is_null)

        return StringStorage(
            bytes(new_buf), new_offsets, validity.finish())

    def to_tuple(self) -> tuple:
        return tuple(self)


# ---------------------------------------------------------------------------
# DecimalStorage — Arrow-format 16-byte big-endian decimal buffer
# ---------------------------------------------------------------------------

def decimal_coefficient(value, scale, *, round_to_scale=False):
    """Shift a decimal exactly without consulting the ambient context."""
    from decimal import Decimal, ROUND_HALF_EVEN
    from ..errors import SerifValueError

    if not value.is_finite():
        raise SerifValueError("Decimal storage requires a finite value")
    if value.is_zero():
        return 0
    sign, digits, exponent = value.as_tuple()
    shift = exponent + scale
    if len(digits) + shift > 38:
        raise OverflowError("Decimal too big for decimal128")
    shifted = Decimal((sign, digits, shift))
    if round_to_scale:
        shifted = shifted.to_integral_value(rounding=ROUND_HALF_EVEN)
    if shifted != int(shifted):
        raise SerifValueError("Decimal cannot be represented at the requested scale")
    return int(shifted)


def _decimal_value(coefficient, scale):
    from decimal import Decimal

    sign, digits, _ = Decimal(coefficient).as_tuple()
    return Decimal((sign, digits, -scale))


class DecimalStorage:
    """
    Fixed-width 16-byte big-endian decimal storage (decimal128).

    Layout
    ------
    _buf:       bytearray    — n*16 bytes, big-endian two's complement.
                               Null positions hold 16 zero bytes (sentinel).
    _scale:     int          — fixed exponent: actual = unscaled / 10^scale
    _precision: int          — max significant digits (Parquet schema metadata)
    _mask:      BitMask|None— null flags (1=valid, 0=null); None = no nulls

    Matches the physical layout of both Parquet FIXED_LEN_BYTE_ARRAY + DECIMAL
    and (after a byte-swap) Arrow decimal128, so I/O fast paths hand the buffer
    in with minimal copying.  All values share the same scale — mixed-scale
    inputs degrade to object dtype through the normal promote_dtype path.
    """

    __slots__ = ('_buf', '_scale', '_precision', '_mask')

    def __init__(self, buf: bytearray, scale: int, precision: int,
                 mask: BitMask | None = None):
        self._buf       = buf
        self._scale     = scale
        self._precision = precision
        self._mask      = mask

    # ------------------------------------------------------------------
    # Construction
    # ------------------------------------------------------------------

    @classmethod
    def from_iterable(cls, values, scale: int, precision: int,
                      nullable: bool = False) -> 'DecimalStorage':
        """
        Build from an iterable of Decimal | None with a fixed scale.

        Explicit fixed-scale conversion uses ROUND_HALF_EVEN.
        Null positions store a 16-byte zero sentinel.
        """
        buf        = bytearray()
        validity   = _BitMaskBuilder()

        for val in values:
            is_null = val is None
            if is_null:
                buf.extend(b'\x00' * 16)
            else:
                unscaled = decimal_coefficient(val, scale, round_to_scale=True)
                if abs(unscaled) >= 10 ** precision:
                    raise OverflowError("Decimal too big for declared precision")
                buf.extend(unscaled.to_bytes(16, 'big', signed=True))
            validity.append(is_null)

        return cls(buf, scale, precision, validity.finish())

    @classmethod
    def from_raw_be(cls, buf, scale: int, precision: int,
                    mask: BitMask | None = None) -> 'DecimalStorage':
        """
        Wrap a pre-built big-endian buffer (Parquet reader). Near-zero copy.
        ``buf`` may be bytes or bytearray.
        """
        return cls(bytearray(buf), scale, precision, mask)

    # ------------------------------------------------------------------
    # Core interface (matches ArrayStorage / TupleStorage / StringStorage)
    # ------------------------------------------------------------------

    def __len__(self) -> int:
        return len(self._buf) // 16

    def __bool__(self) -> bool:
        return len(self._buf) > 0

    def __getitem__(self, idx: int):
        n = len(self)
        if idx < 0:
            idx += n
        if not 0 <= idx < n:
            raise IndexError('decimal index out of range')
        if self._mask is not None and self._mask.is_null(idx):
            return None
        unscaled = int.from_bytes(self._buf[idx * 16:(idx + 1) * 16], 'big', signed=True)
        return _decimal_value(unscaled, self._scale)

    def __iter__(self):
        scale = self._scale
        mask  = self._mask
        buf   = self._buf
        n     = len(self)
        for i in range(n):
            if mask is not None and mask.is_null(i):
                yield None
            else:
                unscaled = int.from_bytes(buf[i * 16:(i + 1) * 16], 'big', signed=True)
                yield _decimal_value(unscaled, scale)

    def is_null(self, idx: int) -> bool:
        return self._mask is not None and self._mask.is_null(idx)

    def slice(self, slc: slice) -> 'DecimalStorage':
        indices  = range(*slc.indices(len(self)))
        new_buf  = bytearray()
        for i in indices:
            new_buf.extend(self._buf[i * 16:(i + 1) * 16])
        new_mask = self._mask[slc] if self._mask is not None else None
        return DecimalStorage(new_buf, self._scale, self._precision, new_mask)

    def take(self, indices) -> 'DecimalStorage':
        buf = self._buf
        mask = self._mask
        length = len(self)
        new_buf = bytearray()
        validity = _BitMaskBuilder()
        for i in indices:
            if i < 0:
                i += length
            if not 0 <= i < length:
                raise IndexError('decimal index out of range')
            new_buf.extend(buf[i * 16:(i + 1) * 16])
            validity.append(mask is not None and mask.is_null(i))
        return DecimalStorage(
            new_buf, self._scale, self._precision, validity.finish())

    def take_pad(self, indices) -> 'DecimalStorage':
        """Gather positions, treating negative indices as null padding."""
        buf = self._buf
        mask = self._mask
        length = len(self)
        new_buf = bytearray()
        validity = _BitMaskBuilder()
        for i in indices:
            if i < 0:
                new_buf.extend(b'\x00' * 16)
                validity.append(True)
                continue
            if not 0 <= i < length:
                raise IndexError('decimal index out of range')
            new_buf.extend(buf[i * 16:(i + 1) * 16])
            validity.append(mask is not None and mask.is_null(i))
        return DecimalStorage(
            new_buf, self._scale, self._precision, validity.finish())

    def to_tuple(self) -> tuple:
        return tuple(self)


# ---------------------------------------------------------------------------
# DateStorage / DatetimeStorage — integer ticks since the Unix epoch
# ---------------------------------------------------------------------------

_EPOCH_ORDINAL = date(1970, 1, 1).toordinal()
_EPOCH_DATETIME = datetime(1970, 1, 1)
_MICROS_PER_DAY = 86_400_000_000


class _TemporalStorage:
    """
    Shared body for fixed-width temporal storage: one integer tick per
    element in an array.array, nulls in a separate BitMask (the ArrayStorage
    split). Null positions hold a 0 tick as sentinel.

    The ticks are Arrow's and Parquet's own encodings (date32 / DATE,
    timestamp[us] / TIMESTAMP_MICROS), and every plain Python value fits, so
    the round trip is lossless. Values with no exact tick (timezone-aware or
    fold=1 datetimes, date/datetime subclasses) never land here: the builder
    degrades the whole column to TupleStorage instead.

    The buffer is named _ticks, not _data, on purpose: accelerators that
    view ArrayStorage._data as plain numbers must never pick temporal
    columns up by attribute shape. They opt in explicitly through
    tick_view(), wherever an operation means the same thing on the ints.

    Subclasses set _KIND, _TYPECODE, the tick bounds of Python's own range
    (_MIN_TICK/_MAX_TICK, which I/O checks before trusting a file's ticks),
    and the scalar conversions _box (tick -> Python value) and _unbox
    (Python value -> tick, or None when the value has no exact tick).
    """

    __slots__ = ('_ticks', '_mask')

    def __init__(self, ticks: array, mask: BitMask | None = None):
        self._ticks = ticks
        self._mask = mask

    def __len__(self) -> int:
        return len(self._ticks)

    def __bool__(self) -> bool:
        return len(self._ticks) > 0

    def __getitem__(self, idx: int) -> Any:
        if self._mask is not None and self._mask.is_null(idx):
            return None
        return self._box(self._ticks[idx])

    def __iter__(self) -> Iterator[Any]:
        box = self._box
        mask = self._mask
        if mask is None:
            yield from map(box, self._ticks)
        else:
            for i, tick in enumerate(self._ticks):
                yield None if mask.is_null(i) else box(tick)

    def is_null(self, idx: int) -> bool:
        return self._mask is not None and self._mask.is_null(idx)

    def tick_view(self) -> ArrayStorage:
        """The ticks as int ArrayStorage, sharing buffer and mask (no copy)."""
        return ArrayStorage(self._ticks, self._mask)

    def slice(self, slc: slice) -> _TemporalStorage:
        new_ticks = self._ticks[slc]
        new_mask = self._mask[slc] if self._mask is not None else None
        return type(self)(new_ticks, new_mask)

    def take(self, indices) -> _TemporalStorage:
        ticks = self._ticks
        mask = self._mask
        new_ticks = array(self._TYPECODE)
        validity = _BitMaskBuilder()
        for i in indices:
            new_ticks.append(ticks[i])
            validity.append(mask is not None and mask.is_null(i))
        return type(self)(new_ticks, validity.finish())

    def take_pad(self, indices) -> _TemporalStorage:
        """Gather positions, treating negative indices as null padding."""
        ticks = self._ticks
        mask = self._mask
        new_ticks = array(self._TYPECODE)
        validity = _BitMaskBuilder()
        for i in indices:
            if i < 0:
                new_ticks.append(0)
                validity.append(True)
            else:
                new_ticks.append(ticks[i])
                validity.append(mask is not None and mask.is_null(i))
        return type(self)(new_ticks, validity.finish())

    def to_tuple(self) -> tuple:
        return tuple(self)

    def private_copy(self) -> _TemporalStorage:
        """Same values, freshly-owned buffers (see ArrayStorage.private_copy)."""
        mask = (BitMask(bytearray(self._mask._buf), len(self._mask))
                if self._mask is not None else None)
        return type(self)(array(self._TYPECODE, self._ticks), mask)

    def write_inplace(self, updates) -> bool:
        """Point writes into the tick buffer (see ArrayStorage.write_inplace).

        DECLINES when any value has no exact tick; the rebuild path then
        degrades the column to TupleStorage. All-or-nothing: every value is
        converted before the first write.
        """
        unbox = self._unbox
        tick_updates = []
        for idx, v in updates:
            if v is None:
                tick_updates.append((idx, None))
                continue
            tick = unbox(v)
            if tick is None:
                return False
            tick_updates.append((idx, tick))

        mask = self._mask
        if mask is None and any(t is None for _, t in tick_updates):
            mask = BitMask.from_size(len(self._ticks))
            self._mask = mask
        ticks = self._ticks
        for idx, tick in tick_updates:
            if tick is None:
                ticks[idx] = 0         # sentinel — position is masked
                mask.set_null(idx)
            else:
                ticks[idx] = tick
                if mask is not None:
                    mask.set_valid(idx)
        return True


class DateStorage(_TemporalStorage):
    """date as int32 days since 1970-01-01 (Arrow date32, Parquet DATE)."""

    __slots__ = ()

    _KIND = date
    _TYPECODE = 'i'
    _MIN_TICK = date.min.toordinal() - _EPOCH_ORDINAL
    _MAX_TICK = date.max.toordinal() - _EPOCH_ORDINAL

    @staticmethod
    def _box(tick: int) -> date:
        return date.fromordinal(tick + _EPOCH_ORDINAL)

    @staticmethod
    def _unbox(value: Any) -> int | None:
        if type(value) is date:
            return value.toordinal() - _EPOCH_ORDINAL
        return None


class DatetimeStorage(_TemporalStorage):
    """
    Naive datetime as int64 microseconds since 1970-01-01T00:00 (Arrow
    timestamp[us], Parquet TIMESTAMP_MICROS).

    A plain date in a datetime column is midnight of that day, the same
    coercion validate_scalar applies on assignment.
    """

    __slots__ = ()

    _KIND = datetime
    _TYPECODE = 'q'
    _MIN_TICK = (date.min.toordinal() - _EPOCH_ORDINAL) * _MICROS_PER_DAY
    _MAX_TICK = (
        (date.max.toordinal() - _EPOCH_ORDINAL + 1) * _MICROS_PER_DAY - 1
    )

    @staticmethod
    def _box(tick: int) -> datetime:
        return _EPOCH_DATETIME + timedelta(microseconds=tick)

    @staticmethod
    def _unbox(value: Any) -> int | None:
        vtype = type(value)
        if vtype is datetime:
            if value.tzinfo is not None or value.fold:
                return None
            # Integer math on the fields: total_seconds() is a float and
            # loses microsecond exactness far from the epoch.
            seconds = (
                (value.toordinal() - _EPOCH_ORDINAL) * 86_400
                + value.hour * 3_600
                + value.minute * 60
                + value.second
            )
            return seconds * 1_000_000 + value.microsecond
        if vtype is date:
            return (value.toordinal() - _EPOCH_ORDINAL) * _MICROS_PER_DAY
        return None


def _warn_temporal_fallback(kind, value):
    if isinstance(value, datetime) and value.tzinfo is not None:
        reason = "is timezone-aware"
    elif isinstance(value, datetime) and value.fold:
        reason = "has fold=1"
    else:
        reason = f"is a {type(value).__name__}, not a plain {kind.__name__}"
    warnings.warn(
        f"{kind.__name__} column: {value!r} {reason}, which native "
        f"{kind.__name__} storage cannot hold exactly. The column falls back "
        "to Python-object storage: values stay exact, but operations on it "
        "run slower.",
        stacklevel=2,
    )


def _temporal_storage_from_known_iterable(values, storage_class):
    """Append epoch ticks directly, degrading once when a value has none."""
    ticks = array(storage_class._TYPECODE)
    validity = _BitMaskBuilder()
    unbox = storage_class._unbox
    iterator = iter(values)

    for value in iterator:
        if value is None:
            ticks.append(0)
            validity.append(True)
            continue
        tick = unbox(value)
        if tick is None:
            _warn_temporal_fallback(storage_class._KIND, value)
            prefix = storage_class(ticks, validity.finish())
            return TupleStorage.from_iterable(
                chain(prefix, (value,), iterator)
            )
        ticks.append(tick)
        validity.append(False)

    return storage_class(ticks, validity.finish())


def _int_storage_from_known_iterable(values):
    """Append ints directly, degrading once when a value exceeds int64."""
    data = array('q')
    validity = _BitMaskBuilder()
    iterator = iter(values)

    for value in iterator:
        if value is None:
            data.append(0)
            validity.append(True)
            continue
        try:
            data.append(value)
        except OverflowError:
            mask = validity.finish()
            prefix = (
                None if mask is not None and mask.is_null(i) else data[i]
                for i in range(len(data))
            )
            return TupleStorage.from_iterable(
                chain(prefix, (value,), iterator)
            )
        validity.append(False)

    return ArrayStorage(data, validity.finish())


def storage_from_dense_materialized(values, kind):
    """Validate inferred promotions before packing a dense numeric column."""
    if kind is bool:
        return BoolStorage(bytearray(values))
    if kind is float:
        # A float column inferred from mixed inputs may contain integers.
        for value in values:
            if type(value) is not float and isinstance(value, int):
                exact_numeric_promotion(value, float)
    return storage_from_dense_numeric(values, kind)


def storage_from_dense_numeric(values, kind):
    """Pack non-null integers or floats whose promotions are already validated."""
    if kind is int:
        try:
            return ArrayStorage(array('q', values))
        except OverflowError:
            # Python integers remain exact when they do not fit int64.
            return TupleStorage.from_iterable(values)
    if kind is float:
        return ArrayStorage(array('d', values))
    raise TypeError(f"unsupported dense storage kind: {kind!r}")


def storage_from_known_iterable(values, kind):
    """Build canonical storage in one pass when the result kind is known."""
    if kind is bool:
        return BoolStorage.from_iterable(values)
    if kind is int:
        return _int_storage_from_known_iterable(values)
    if kind is float:
        return ArrayStorage.from_iterable(
            values,
            typecode='d',
            nullable=True,
        )
    if kind is complex:
        return TupleStorage.from_iterable(
            exact_numeric_promotion(value, complex)
            if isinstance(value, int) else complex(value) if value is not None else None
            for value in values
        )
    if kind is str:
        return StringStorage.from_iterable(values)
    if kind is date:
        return _temporal_storage_from_known_iterable(values, DateStorage)
    if kind is datetime:
        return _temporal_storage_from_known_iterable(values, DatetimeStorage)
    return TupleStorage.from_iterable(values)


def storage_from_repeated(value, kind, length):
    """Storage holding `value` `length` times, built in bulk.

    Same result as storage_from_known_iterable(repeat(value, length), kind):
    each buffer is one value's lane repeated (bytes/array multiplication, a
    stepped offsets range), never a per-element loop. Values the bulk forms
    can't hold exactly (ints past int64, temporals with no exact tick,
    strings past the uint32 offset limit) take the per-element builder,
    which degrades or raises as it always has.
    """
    if value is None:
        return TupleStorage((None,) * length)
    if kind is bool:
        return BoolStorage(bytearray([1 if value else 0]) * length)
    if kind is int:
        if -2**63 <= value < 2**63:
            return ArrayStorage(array('q', [value]) * length)
    elif kind is float:
        if isinstance(value, int):
            value = exact_numeric_promotion(value, float)
        return ArrayStorage(array('d', [value]) * length)
    elif kind is str:
        encoded = value.encode('utf-8')
        width = len(encoded)
        if width * length <= 0xFFFFFFFF:
            offsets = (
                array('I', range(0, width * length + 1, width))
                if width
                else array('I', [0]) * (length + 1)
            )
            return StringStorage(encoded * length, offsets)
    elif kind is date or kind is datetime:
        storage_class = DateStorage if kind is date else DatetimeStorage
        tick = storage_class._unbox(value)
        if tick is not None:
            return storage_class(array(storage_class._TYPECODE, [tick]) * length)
    else:
        return TupleStorage((value,) * length)
    return storage_from_known_iterable(repeat(value, length), kind)


def storage_has_nulls(storage):
    """Return whether physical storage contains at least one null value."""
    if isinstance(storage, (
            ArrayStorage, BoolStorage, StringStorage, _TemporalStorage)):
        return storage._mask is not None
    return any(value is None for value in storage)


def _concatenate_masks(storages) -> BitMask | None:
    """Combine storage masks without materializing any storage values."""
    if all(storage._mask is None for storage in storages):
        return None

    validity = _BitMaskBuilder()
    for storage in storages:
        mask = storage._mask
        if mask is None:
            for _ in range(len(storage)):
                validity.append(False)
        else:
            for is_null in mask:
                validity.append(is_null)
    return validity.finish()


def concatenate_storages(storages):
    """Concatenate homogeneous Serif storage without boxing its values."""
    storages = tuple(storages)
    if not storages:
        raise ValueError("cannot concatenate an empty storage sequence")

    first = storages[0]
    if all(isinstance(storage, ArrayStorage) for storage in storages):
        data = array(first._data.typecode)
        for storage in storages:
            # Older pickled categories use signed 64-bit codes. array.extend
            # requires matching typecodes even when every value fits.
            values = storage._data
            data.extend(values if values.typecode == data.typecode else iter(values))
        return ArrayStorage(data, _concatenate_masks(storages))

    if all(isinstance(storage, BoolStorage) for storage in storages):
        data = bytearray()
        for storage in storages:
            data.extend(storage._data)
        return BoolStorage.from_raw(data, _concatenate_masks(storages))

    if all(isinstance(storage, StringStorage) for storage in storages):
        raw_parts = []
        offsets = array('I', [0])
        total = 0
        for storage in storages:
            raw_parts.append(storage._buf)
            offsets.extend(total + offset for offset in storage._offsets[1:])
            total += len(storage._buf)
        return StringStorage.from_raw(
            b''.join(raw_parts), offsets, _concatenate_masks(storages))

    if all(isinstance(storage, DecimalStorage) for storage in storages):
        return DecimalStorage(
            bytearray(b''.join(storage._buf for storage in storages)),
            first._scale,
            first._precision,
            _concatenate_masks(storages),
        )

    if isinstance(first, _TemporalStorage) and all(
            type(storage) is type(first) for storage in storages):
        ticks = array(first._TYPECODE)
        for storage in storages:
            ticks.extend(storage._ticks)
        return type(first)(ticks, _concatenate_masks(storages))

    if all(isinstance(storage, TupleStorage) for storage in storages):
        return TupleStorage(tuple(
            value
            for storage in storages
            for value in storage._data
        ))

    raise TypeError("storages must share a supported physical type")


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


def sort_key_storage(storage):
    """Category codes and temporal ticks preserve the declared sort order."""
    if isinstance(storage, _CategoryStorage):
        return storage._codes
    if isinstance(storage, _TemporalStorage):
        return storage.tick_view()
    return storage
