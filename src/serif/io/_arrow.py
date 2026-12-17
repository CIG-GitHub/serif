"""
OPTIONAL pyarrow-accelerated Parquet reading — EXPERIMENT.

serif stays zero-dependency: this module only imports when pyarrow happens
to be installed, and nothing anywhere requires it. numpy is OPTIONAL — it
accelerates two steps (the decimal byte-swap and the bool bit-unpack), but
pyarrow >= 25 no longer pulls it in, so when it is absent those steps fall
back to pure Python: identical results, just slower. The doctrine being
prototyped:

  * python in → python out. Whatever backend decodes the file, the Table
    that comes back surfaces concrete Python values (int, float, str,
    bool, date, datetime, None) — never pyarrow or numpy scalars.
    Enforced by the conformance tests in tests/test_parquet_arrow.py.

  * Accelerators may widen TRANSPORT, never SEMANTICS. pyarrow can decode
    codecs/encodings the pure reader can't (snappy, dictionary, V2 pages)
    — same values, better transport, fine. But types serif rejects
    (nanosecond timestamps, unsigned 32/64-bit ints, decimal256) must still
    reject: any column type outside the supported set declines the WHOLE
    file back to the pure reader, whose errors are the ones users see.

Supported: everything serif's own writer emits — int64, float64, string,
bool, date32, timestamp[us/ms], decimal128, null — so every serif-written file
takes this path. Foreign types whose values the pure reader also surfaces
widen EXACTLY in C first (see _target_type): small/32-bit ints → int64,
float32 → float64, large_string → string, date64 → date32, and
dictionary-encoded columns decode to their value type.

Why this is fast: serif's storage layout is deliberately arrow-shaped.
  * strings   — arrow string arrays are (validity, int32 offsets, UTF-8
                buffer); StringStorage.from_raw takes exactly that. Two
                buffer copies, ZERO decode calls.
  * numerics  — data buffer → array.frombytes: one memcpy, no boxing.
  * validity  — arrow validity bitmaps and BitMask share the identical
                layout (one packed bit per element, LSB-first, 1=valid),
                so arrow's validity buffer IS a BitMask buffer: one memcpy,
                no bit twiddling, no per-row Python loop, no numpy needed.
  * bools     — arrow bit-packed values → BoolStorage's 0/1 bytes: one
                unpack pass (a single numpy C call when available), no
                interned-bool boxing.
  * temporal  — arrow date32 days and timestamp[us] micros ARE serif's
                DateStorage / DatetimeStorage ticks: one buffer copy, no
                date objects built. timestamp[ms] scales to us in C first.
"""

from __future__ import annotations

import pyarrow as _pa
import pyarrow.parquet as _pq

from datetime import date as _date, datetime as _datetime
from decimal import Decimal as _Decimal

from .._execution import DECLINED
from ..vector import Vector
from .._vector._arrow import storage as _arrow_storage
from .._vector.dtype import Schema as _Schema
from .._vector.storage import DateStorage as _DateStorage
from .._vector.storage import DatetimeStorage as _DatetimeStorage


class _DeclineFile(Exception):
    """A column's values are outside what serif reads: decline the WHOLE
    file, so the pure reader's error is the one users see."""


def _target_type(t):
    """
    Map an arrow column type to the type to decode as, or `DECLINED`.

    Identity for the types serif's writer emits. A handful of foreign types
    additionally widen to a supported type — legal because the widening is
    EXACT and the pure reader accepts the same parquet columns and surfaces
    the same Python values (transport, not semantics):

      * int8/16/32, uint8/16 → int64 — all surface as Python int either way
      * float32 → float64            — every float32 is exact in float64
      * large_string → string        — same bytes, narrower offsets (a
                                       column past 2 GB fails the cast and
                                       declines via try_read's guard)
      * date64 → date32              — parquet DATE is days; day-aligned
      * dictionary<supported>        — decodes to its value type: parquet
                                       dictionary pages are compression,
                                       not a categorical claim, and the
                                       pure reader surfaces plain values

    Types serif REJECTS (nanosecond timestamps, uint32/64, decimal256)
    return `DECLINED`: the whole file declines, and the pure reader's refusal
    is what users see, with pyarrow installed or not.
    """
    if _pa.types.is_null(t):
        # Parquet's Null logical type: no values to decode, every row None.
        return t
    if _pa.types.is_dictionary(t):
        vt = t.value_type
        return (_target_type(vt)
                if not _pa.types.is_dictionary(vt) else DECLINED)
    if (_pa.types.is_int64(t) or _pa.types.is_float64(t)
            or _pa.types.is_string(t) or _pa.types.is_boolean(t)
            or _pa.types.is_date32(t)):
        return t
    if (_pa.types.is_int8(t) or _pa.types.is_int16(t) or _pa.types.is_int32(t)
            or _pa.types.is_uint8(t) or _pa.types.is_uint16(t)):
        return _pa.int64()
    if _pa.types.is_float32(t):
        return _pa.float64()
    if _pa.types.is_large_string(t):
        return _pa.string()
    if _pa.types.is_date64(t):
        return _pa.date32()
    # Nanos decline: the pure reader raises its truncation-refusal error,
    # exactly as it would with pyarrow absent. Semantics stay serif's.
    if _pa.types.is_timestamp(t) and t.unit in ('us', 'ms'):
        return t
    # decimal128 only; decimal256 declines (serif has no 256-bit backend).
    if _pa.types.is_decimal(t) and t.bit_width == 128:
        return t
    return DECLINED


def try_read(path):
    """
    Read `path` via pyarrow if every column type is supported.

    Returns a Table or `DECLINED` for whole-file fallback to the pure reader.
    Declining covers unsupported column types (semantics stay
    serif's: the pure reader raises its own loud errors) and any pyarrow
    parse failure (so corrupt files surface serif's messages, not arrow's).
    """
    from ..table import Table

    # Decline must be CHEAP: check the schema from the footer metadata
    # BEFORE decoding any data.
    try:
        pf = _pq.ParquetFile(path)
    except (_pa.ArrowException, OSError):
        return DECLINED

    schema  = pf.schema_arrow
    if not len(schema):
        # The pure reader checks the footer row count before returning 0x0.
        return DECLINED
    targets = [_target_type(field.type) for field in schema]
    if any(target is DECLINED for target in targets):
        return DECLINED

    try:
        table = pf.read()
    except (_pa.ArrowException, OSError):
        return DECLINED

    # Arrow-layer failures during conversion (cast overflow, string concat
    # past 2 GB, …) decline like any other pyarrow failure — the pure
    # reader's errors surface. Serif bugs (IndexError etc.) stay loud.
    try:
        cols = []
        for i, (field, target) in enumerate(zip(schema, targets)):
            chunked = table.column(i)
            if chunked.type != target:
                # C-level normalization: dictionary decode / exact widen.
                chunked = chunked.cast(target)
            if chunked.num_chunks == 1:
                arr = chunked.chunk(0)
            elif chunked.num_chunks == 0:
                arr = _pa.array([], type=target)
            else:
                arr = _pa.concat_arrays(chunked.chunks)
            if arr.offset != 0:
                # The buffer math below assumes offset 0. Fresh reads always
                # are; decline rather than risk a misread.
                return DECLINED
            cols.append(_to_vector(arr, field.name, field.nullable))
        return Table._from_columns_nocopy(cols)
    except (_pa.ArrowException, OSError, _DeclineFile):
        return DECLINED


def try_read_column(path, column_index, row_groups, batched=False):
    """Decode one projected Parquet column.

    With ``batched=False``, Arrow reads and converts the projection once.
    With ``batched=True``, the result is grouped by row group and split into
    bounded batches so the caller can apply Serif's byte masks without
    retaining a whole unfiltered payload column. Returns nested Vector
    pieces, or `DECLINED` to fall through to the pure reader.
    """
    try:
        pf = _pq.ParquetFile(path)
    except (_pa.ArrowException, OSError):
        return DECLINED

    schema = pf.schema_arrow
    targets = [_target_type(field.type) for field in schema]
    if any(target is DECLINED for target in targets):
        return DECLINED

    field = schema.field(column_index)
    # ParquetFile projection is name-based; duplicate names are legal in
    # Serif, so decline rather than risk selecting the wrong occurrence.
    if schema.names.count(field.name) != 1:
        return DECLINED

    try:
        target = targets[column_index]
        if not batched:
            chunked = pf.read_row_groups(
                row_groups, columns=[field.name]).column(0)
            if chunked.type != target:
                chunked = chunked.cast(target)
            if chunked.num_chunks == 1:
                arr = chunked.chunk(0)
            elif chunked.num_chunks == 0:
                arr = _pa.array([], type=target)
            else:
                arr = _pa.concat_arrays(chunked.chunks)
            if arr.offset != 0:
                return DECLINED
            return [[_to_vector(arr, field.name, field.nullable)]]

        groups = []
        for row_group in row_groups:
            vectors = []
            for batch in pf.iter_batches(
                    row_groups=[row_group], columns=[field.name]):
                arr = batch.column(0)
                if arr.type != target:
                    arr = arr.cast(target)
                if arr.offset != 0:
                    return DECLINED
                vectors.append(_to_vector(arr, field.name, field.nullable))
            groups.append(vectors)
        return groups
    except (_pa.ArrowException, OSError, _DeclineFile):
        return DECLINED


def _wrap_storage(storage, dtype, name):
    if storage is DECLINED:
        raise RuntimeError(
            "Arrow storage adapter declined a normalized Parquet array")
    return Vector._from_storage(storage, dtype, name=name)


def _to_vector(arr, name, nullable):
    # arr is already normalized to a _target_type (try_read casts), so its
    # own type — not the file schema's — is what decodes here.
    n = len(arr)
    t = arr.type

    if _pa.types.is_null(t):
        # The same all-None object column the pure reader builds.
        return Vector._from_iterable_known_dtype(
            [None] * n, _Schema(object, nullable), name=name)

    if _pa.types.is_string(t):
        dtype = _Schema(str, nullable)
        if n == 0:
            return Vector._from_iterable_known_dtype([], dtype, name=name)
        return _wrap_storage(
            _arrow_storage.string_storage(arr), dtype, name)

    if _pa.types.is_int64(t) or _pa.types.is_float64(t):
        kind = int if _pa.types.is_int64(t) else float
        dtype = _Schema(kind, nullable)
        if n == 0:
            return Vector._from_iterable_known_dtype([], dtype, name=name)
        return _wrap_storage(
            _arrow_storage.numeric_storage(arr), dtype, name)

    if _pa.types.is_decimal(t):
        dtype = _Schema(_Decimal, nullable)
        return _wrap_storage(
            _arrow_storage.decimal_storage(arr), dtype, name)

    if _pa.types.is_boolean(t):
        dtype = _Schema(bool, nullable)
        if n == 0:
            return Vector._from_iterable_known_dtype([], dtype, name=name)
        return _wrap_storage(
            _arrow_storage.bool_storage(arr), dtype, name)

    # date32 / timestamp → the epoch-tick storage the pure reader builds.
    if _pa.types.is_date32(t):
        kind, storage_class = _date, _DateStorage
    else:  # timestamp[us/ms], per _target_type
        kind, storage_class = _datetime, _DatetimeStorage
        if t.tz is not None:
            # The pure reader surfaces naive datetimes (µs since epoch,
            # no zone). Cast tz-aware columns to naive in C so both paths
            # agree; same underlying instant, same values out.
            arr = arr.cast(_pa.timestamp(t.unit))
        if t.unit == 'ms':
            # Safe cast: an overflowing scale raises ArrowInvalid, which
            # declines the file like any other arrow conversion failure.
            arr = arr.cast(_pa.timestamp('us'))
    dtype = _Schema(kind, nullable)
    storage = _arrow_storage.temporal_storage(arr, storage_class)
    if storage is DECLINED:
        raise _DeclineFile(name)
    return Vector._from_storage(storage, dtype, name=name)
