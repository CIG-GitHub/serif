"""
Parquet read/write for serif Tables.

This is a deliberately minimal, zero-dependency "round-trippable subset":

  WRITE — produces valid Parquet 2.x (PLAIN encoding, UNCOMPRESSED).
           Any Parquet reader (pyarrow, DuckDB, pandas, Spark) can consume it.

  READ  — reads Parquet written by this module; also handles PLAIN-encoded,
           UNCOMPRESSED or GZIP-compressed files from other tools.
           Snappy raises with an informative error. Anything the reader
           cannot decode FAITHFULLY raises rather than misreads: DataPage V2,
           dictionary/RLE value encodings, and type annotations with no
           faithful Python value (DECIMAL, TIME, unsigned 32/64-bit ints,
           nanosecond timestamps) — never silent wrong values.

Supported column types (write & read):
    bool      → BOOLEAN  (bit-packed)
    int       → INT64    (ArrayStorage 'q' only; TupleStorage raises — ints
                          may be arbitrarily wide, which doesn't fit INT64)
    float     → DOUBLE
    str       → BYTE_ARRAY + ConvertedType=UTF8
    date      → INT32    + ConvertedType=DATE (days since 1970-01-01)
    datetime  → INT64    + TIMESTAMP(MICROS, isAdjustedToUTC=false) (µs since epoch)

    all-None  → INT32    + LogicalType=Null (every row null, no value bytes);
                           reads back as an all-None object column

object (mixed-type) columns and unsupported physical types raise SerifTypeError.
External files with dictionary encoding or nested schemas are not supported.
"""

from __future__ import annotations

import array as _pyarray
import os as _os
import struct as _struct
import tempfile as _tempfile
from datetime import date as _date, datetime as _datetime, timedelta as _timedelta
from decimal import Decimal as _Decimal

from .._execution import DECLINED
from .._validation import reject_boolean_position
from .._validation import require_table_shape
from ..errors import SerifIndexError, SerifTypeError, SerifValueError
from ..vector import Vector
from .._vector.nullable import BitMask
from .._vector.nullable import _BitMaskBuilder
from .._vector.categorical import _Category
from .._vector.selection import filter_storage as _filter_storage
from .._vector.storage import (
    ArrayStorage,
    BoolStorage,
    DateStorage,
    DatetimeStorage,
    DecimalStorage,
    StringStorage,
    TupleStorage,
    concatenate_storages,
    decimal_coefficient,
)

# ---------------------------------------------------------------------------
# Optional pyarrow acceleration (read side) — EXPERIMENT
# ---------------------------------------------------------------------------
# serif stays zero-dependency: pyarrow is never required. When it happens to
# be installed, _arrow.py may decode a supported file faster and must hand
# back an IDENTICAL Table (python in → python out; see
# tests/test_parquet_arrow.py). Accelerators may widen TRANSPORT (codecs,
# encodings), never SEMANTICS (types serif rejects still reject — the
# accelerator declines and this module's errors surface).
# _USE_ARROW is a private switch for tests/benchmarks, not API.
_USE_ARROW = True
_arrow_accel = None
_arrow_accel_checked = False


def _load_arrow_accel():
    """Import and cache the optional backend only when data needs decoding."""
    global _arrow_accel, _arrow_accel_checked

    if not _USE_ARROW:
        return None
    if not _arrow_accel_checked:
        try:
            from . import _arrow as accelerator
        except ImportError:            # pyarrow not installed
            accelerator = None
        _arrow_accel = accelerator
        _arrow_accel_checked = True
    return _arrow_accel

# ---------------------------------------------------------------------------
# File-level constants
# ---------------------------------------------------------------------------

_MAGIC = b'PAR1'

# ---------------------------------------------------------------------------
# Parquet enum constants  (from parquet.thrift)
# ---------------------------------------------------------------------------

# Type (physical)
_T_BOOLEAN              = 0
_T_INT32                = 1
_T_INT64                = 2
_T_FLOAT                = 4
_T_DOUBLE               = 5
_T_BYTE_ARRAY           = 6
_T_FIXED_LEN_BYTE_ARRAY = 7

# FieldRepetitionType
_REP_REQUIRED = 0
_REP_OPTIONAL = 1

# ConvertedType
_CT_UTF8             = 0
_CT_DATE             = 6
_CT_DECIMAL          = 5
_CT_TIMESTAMP_MILLIS = 9
_CT_TIMESTAMP_MICROS = 10

# LogicalType union field ids (SchemaElement field 10). Newer writers use
# these instead of (or alongside) ConvertedType; TIMESTAMP_NANOS and UUID
# exist ONLY here, so the reader must look or it misreads them as raw ints.
_LT_STRING    = 1
_LT_TIMESTAMP = 8
_LT_NULL      = 11   # NullType (thrift name UNKNOWN): every value is null

_LT_NAMES = {1: 'STRING', 2: 'MAP', 3: 'LIST', 4: 'ENUM', 5: 'DECIMAL',
             6: 'DATE', 7: 'TIME', 8: 'TIMESTAMP', 10: 'INTEGER',
             11: 'UNKNOWN', 12: 'JSON', 13: 'BSON', 14: 'UUID',
             15: 'FLOAT16'}

# TimeUnit union field ids (TimestampType field 2)
_TU_MILLIS = 1
_TU_MICROS = 2
_TU_NANOS  = 3

# Encoding
_ENC_PLAIN = 0
_ENC_RLE   = 3

# CompressionCodec
_CODEC_UNCOMPRESSED = 0
_CODEC_GZIP         = 2
_CODEC_SNAPPY       = 1

# PageType
_PAGE_DATA       = 0
_PAGE_DICTIONARY = 2
_PAGE_DATA_V2    = 3

# ---------------------------------------------------------------------------
# Thrift compact binary — type codes
# ---------------------------------------------------------------------------

_TC_BOOL_TRUE  = 1
_TC_BOOL_FALSE = 2
_TC_BYTE       = 3
_TC_I16        = 4
_TC_I32        = 5
_TC_I64        = 6
_TC_DOUBLE_TC  = 7
_TC_BINARY     = 8
_TC_LIST       = 9
_TC_SET        = 10
_TC_MAP        = 11
_TC_STRUCT     = 12

# ---------------------------------------------------------------------------
# Thrift compact binary — encode helpers
# ---------------------------------------------------------------------------

def _varint_encode(n: int) -> bytes:
    """Encode a non-negative integer as a little-endian varint."""
    buf = bytearray()
    while n > 0x7F:
        buf.append((n & 0x7F) | 0x80)
        n >>= 7
    buf.append(n & 0x7F)
    return bytes(buf)


def _zigzag32(n: int) -> int:
    return ((n << 1) ^ (n >> 31)) & 0xFFFFFFFF


def _zigzag64(n: int) -> int:
    return ((n << 1) ^ (n >> 63)) & 0xFFFFFFFFFFFFFFFF


def _enc_i32(n: int) -> bytes:
    return _varint_encode(_zigzag32(n))


def _enc_i64(n: int) -> bytes:
    return _varint_encode(_zigzag64(n))


def _enc_str(s: str) -> bytes:
    b = s.encode('utf-8')
    return _varint_encode(len(b)) + b


def _enc_list_hdr(count: int, elem_type: int) -> bytes:
    """
    Thrift compact list header.
    count < 15  → 1 byte: (count << 4) | elem_type
    count >= 15 → 1 byte: 0xF0 | elem_type, then count as varint
    """
    if count < 15:
        return bytes([(count << 4) | elem_type])
    return bytes([0xF0 | elem_type]) + _varint_encode(count)


class _ThriftWriter:
    """Incremental Thrift compact binary struct builder."""

    __slots__ = ('_buf', '_last_fid')

    def __init__(self) -> None:
        self._buf: bytearray = bytearray()
        self._last_fid: int = 0

    # -- private ----------------------------------------------------------

    def _fhdr(self, field_id: int, type_code: int) -> bytes:
        delta = field_id - self._last_fid
        self._last_fid = field_id
        if 1 <= delta <= 15:
            return bytes([(delta << 4) | type_code])
        # Long form: type byte (low 4 bits only) then zigzag i16 field id
        return bytes([type_code]) + _enc_i32(field_id)

    # -- public field writers ---------------------------------------------

    def bool_(self, fid: int, value: bool) -> None:
        code = _TC_BOOL_TRUE if value else _TC_BOOL_FALSE
        self._buf.extend(self._fhdr(fid, code))
        # Boolean value is encoded in the type code; no separate byte.

    def i32(self, fid: int, value: int) -> None:
        self._buf.extend(self._fhdr(fid, _TC_I32))
        self._buf.extend(_enc_i32(value))

    def i64(self, fid: int, value: int) -> None:
        self._buf.extend(self._fhdr(fid, _TC_I64))
        self._buf.extend(_enc_i64(value))

    def string(self, fid: int, value: str) -> None:
        self._buf.extend(self._fhdr(fid, _TC_BINARY))
        self._buf.extend(_enc_str(value))

    def struct(self, fid: int, inner: bytes) -> None:
        """Write a struct field. `inner` must already end with a stop byte."""
        self._buf.extend(self._fhdr(fid, _TC_STRUCT))
        self._buf.extend(inner)

    def list_i32(self, fid: int, values: list) -> None:
        self._buf.extend(self._fhdr(fid, _TC_LIST))
        self._buf.extend(_enc_list_hdr(len(values), _TC_I32))
        for v in values:
            self._buf.extend(_enc_i32(v))

    def list_str(self, fid: int, values: list) -> None:
        self._buf.extend(self._fhdr(fid, _TC_LIST))
        self._buf.extend(_enc_list_hdr(len(values), _TC_BINARY))
        for s in values:
            self._buf.extend(_enc_str(s))

    def list_struct(self, fid: int, structs: list) -> None:
        """Write a list of pre-serialised struct byte strings."""
        self._buf.extend(self._fhdr(fid, _TC_LIST))
        self._buf.extend(_enc_list_hdr(len(structs), _TC_STRUCT))
        for s in structs:
            self._buf.extend(s)

    def stop(self) -> bytes:
        """Append stop byte and return the finished struct bytes."""
        self._buf.append(0x00)
        return bytes(self._buf)


# ---------------------------------------------------------------------------
# Thrift compact binary — decode helpers
# ---------------------------------------------------------------------------

def _varint_decode(data, pos: int):
    """Decode unsigned varint. Returns (value, new_pos)."""
    result = shift = 0
    while True:
        b = data[pos]; pos += 1
        result |= (b & 0x7F) << shift
        if not (b & 0x80):
            return result, pos
        shift += 7


def _zzdec(n: int) -> int:
    """Zigzag decode."""
    return (n >> 1) ^ -(n & 1)


def _dec_i32(data, pos):
    n, pos = _varint_decode(data, pos)
    return _zzdec(n), pos


def _dec_i64(data, pos):
    n, pos = _varint_decode(data, pos)
    return _zzdec(n), pos


def _dec_str(data, pos):
    length, pos = _varint_decode(data, pos)
    return bytes(data[pos:pos + length]).decode('utf-8'), pos + length


def _skip_field(data, pos: int, type_code: int) -> int:
    """Skip past a Thrift field value. Returns new pos."""
    if type_code in (_TC_BOOL_TRUE, _TC_BOOL_FALSE):
        pass  # value encoded in type byte
    elif type_code == _TC_BYTE:
        # i8 is one raw byte, not a varint. IntType.bitWidth is the notable
        # user — skipping it as zero-width would desync the footer parse.
        pos += 1
    elif type_code in (_TC_I16, _TC_I32):
        _, pos = _varint_decode(data, pos)
    elif type_code == _TC_I64:
        _, pos = _varint_decode(data, pos)
    elif type_code == _TC_DOUBLE_TC:
        pos += 8
    elif type_code == _TC_BINARY:
        length, pos = _varint_decode(data, pos)
        pos += length
    elif type_code == _TC_STRUCT:
        pos = _skip_struct(data, pos)
    elif type_code in (_TC_LIST, _TC_SET):
        pos = _skip_list_or_set(data, pos)
    elif type_code == _TC_MAP:
        pos = _skip_map(data, pos)
    return pos


def _skip_struct(data, pos: int) -> int:
    last = 0
    while True:
        b = data[pos]; pos += 1
        if b == 0:
            return pos
        tc = b & 0x0F
        delta = (b >> 4) & 0x0F
        if delta:
            last += delta
        else:
            # Long-form header: field id follows as zigzag varint. Consume it
            # exactly once — decoding it twice desyncs the whole footer parse.
            last, pos = _dec_i32(data, pos)
        pos = _skip_field(data, pos, tc)


def _list_header(data, pos: int):
    """Decode a compact list/set header. Returns (elem_type, count, new_pos).

    Every element occupies at least one byte, so a count beyond the bytes
    left is corrupt. Rejecting it here keeps a tiny footer from claiming
    billions of elements and looping on them. IndexError is the parser's
    truncation signal; callers turn it into SerifValueError.
    """
    b = data[pos]; pos += 1
    count = (b >> 4) & 0x0F
    if count == 0x0F:
        count, pos = _varint_decode(data, pos)
    if count > len(data) - pos:
        raise IndexError(
            f"Thrift list claims {count} elements; "
            f"{len(data) - pos} bytes remain")
    return b & 0x0F, count, pos


def _skip_elem(data, pos: int, type_code: int) -> int:
    """Skip one list/set/map element. Unlike a struct field, a bool element
    is a full byte — only field headers fold the bool into the type nibble."""
    if type_code in (_TC_BOOL_TRUE, _TC_BOOL_FALSE):
        return pos + 1
    return _skip_field(data, pos, type_code)


def _skip_list_or_set(data, pos: int) -> int:
    et, count, pos = _list_header(data, pos)
    for _ in range(count):
        pos = _skip_elem(data, pos, et)
    return pos


def _skip_map(data, pos: int) -> int:
    n, pos = _varint_decode(data, pos)
    if n == 0:
        return pos
    # Each entry is a key and a value, at least one byte apiece.
    if 2 * n > len(data) - pos:
        raise IndexError(
            f"Thrift map claims {n} entries; {len(data) - pos} bytes remain")
    types = data[pos]; pos += 1
    kt = (types >> 4) & 0x0F
    vt = types & 0x0F
    for _ in range(n):
        pos = _skip_elem(data, pos, kt)
        pos = _skip_elem(data, pos, vt)
    return pos


# ---------------------------------------------------------------------------
# Parquet struct encoding
# ---------------------------------------------------------------------------

def _enc_schema_element(name: str, phys_type, conv_type, rep_type,
                         num_children=None) -> bytes:
    """
    SchemaElement fields:
      1: type (i32)            — absent for root group
      3: repetition_type (i32)
      4: name (string)
      5: num_children (i32)   — only for root/groups
      6: converted_type (i32) — optional
    """
    w = _ThriftWriter()
    if phys_type is not None:
        w.i32(1, phys_type)
    w.i32(3, rep_type)
    w.string(4, name)
    if num_children is not None:
        w.i32(5, num_children)
    if conv_type == _CT_TIMESTAMP_MICROS:
        # A naive wall time must not be advertised as a UTC instant.
        unit = _ThriftWriter()
        unit.struct(_TU_MICROS, bytes(1))
        stamp = _ThriftWriter()
        stamp.bool_(1, False)
        stamp.struct(2, unit.stop())
        logical = _ThriftWriter()
        logical.struct(_LT_TIMESTAMP, stamp.stop())
        w.struct(10, logical.stop())
    elif conv_type is not None:
        w.i32(6, conv_type)
    return w.stop()


def _enc_null_schema_element(name: str) -> bytes:
    """
    SchemaElement for a column with no known values: INT32 + LogicalType Null.

    This is how pyarrow and DuckDB write an all-null column. The physical
    type is a placeholder; no value bytes are ever written. The spec
    requires OPTIONAL repetition, and there is no ConvertedType for Null.

    Fields written (ascending id order for Thrift compact):
      1:  type            = INT32
      3:  repetition_type = OPTIONAL
      4:  name
      10: logicalType     = union{11: NullType{}}
    """
    null_type = _ThriftWriter()
    null_type.struct(_LT_NULL, _ThriftWriter().stop())

    w = _ThriftWriter()
    w.i32(1, _T_INT32)
    w.i32(3, _REP_OPTIONAL)
    w.string(4, name)
    w.struct(10, null_type.stop())
    return w.stop()


def _enc_decimal_schema_element(name: str, rep_type: int,
                                 scale: int, precision: int) -> bytes:
    """
    SchemaElement for DECIMAL columns (FIXED_LEN_BYTE_ARRAY + DECIMAL annotation).

    Fields written (must be in ascending id order for Thrift compact):
      1: type          = FIXED_LEN_BYTE_ARRAY
      2: type_length   = 16  (decimal128)
      3: repetition_type
      4: name
      6: converted_type = DECIMAL
      7: scale
      8: precision
    """
    w = _ThriftWriter()
    w.i32(1, _T_FIXED_LEN_BYTE_ARRAY)
    w.i32(2, 16)
    w.i32(3, rep_type)
    w.string(4, name)
    w.i32(6, _CT_DECIMAL)
    w.i32(7, scale)
    w.i32(8, precision)
    return w.stop()


def _enc_data_page_header(num_values: int) -> bytes:
    """
    DataPageHeader fields:
      1: num_values (i32)
      2: encoding (i32)                = PLAIN
      3: definition_level_encoding (i32) = RLE
      4: repetition_level_encoding (i32) = RLE
    """
    w = _ThriftWriter()
    w.i32(1, num_values)
    w.i32(2, _ENC_PLAIN)
    w.i32(3, _ENC_RLE)
    w.i32(4, _ENC_RLE)
    return w.stop()


def _enc_page_header(uncompressed: int, compressed: int,
                      data_page_hdr: bytes) -> bytes:
    """
    PageHeader fields:
      1: type (i32)                  = DATA_PAGE
      2: uncompressed_page_size (i32)
      3: compressed_page_size (i32)
      5: data_page_header (struct)
    """
    w = _ThriftWriter()
    w.i32(1, _PAGE_DATA)
    w.i32(2, uncompressed)
    w.i32(3, compressed)
    w.struct(5, data_page_hdr)
    return w.stop()


def _enc_column_metadata(phys_type: int, conv_type, col_name: str,
                          codec: int, num_values: int,
                          total_uncompressed: int, total_compressed: int,
                          data_page_offset: int, nullable: bool) -> bytes:
    """
    ColumnMetaData fields:
      1: type (i32)
      2: encodings (list<i32>)
      3: path_in_schema (list<string>)
      4: codec (i32)
      5: num_values (i64)
      6: total_uncompressed_size (i64)
      7: total_compressed_size (i64)
      9: data_page_offset (i64)
    """
    # Document encodings used: always PLAIN for data; RLE for def levels if nullable
    encodings = [_ENC_PLAIN, _ENC_RLE] if nullable else [_ENC_PLAIN]
    w = _ThriftWriter()
    w.i32(1, phys_type)
    w.list_i32(2, encodings)
    w.list_str(3, [col_name])
    w.i32(4, codec)
    w.i64(5, num_values)
    w.i64(6, total_uncompressed)
    w.i64(7, total_compressed)
    w.i64(9, data_page_offset)
    return w.stop()


def _enc_column_chunk(meta_bytes: bytes, file_offset: int) -> bytes:
    """
    ColumnChunk fields:
      2: file_offset (i64)   — offset of first data page
      3: meta_data (struct)  — inline ColumnMetaData
    """
    w = _ThriftWriter()
    w.i64(2, file_offset)
    w.struct(3, meta_bytes)
    return w.stop()


def _enc_row_group(col_chunks: list, total_bytes: int, num_rows: int) -> bytes:
    """
    RowGroup fields:
      1: columns (list<ColumnChunk>)
      2: total_byte_size (i64)
      3: num_rows (i64)
    """
    w = _ThriftWriter()
    w.list_struct(1, col_chunks)
    w.i64(2, total_bytes)
    w.i64(3, num_rows)
    return w.stop()


def _enc_file_metadata(schema_elems: list, row_groups: list,
                        num_rows: int) -> bytes:
    """
    FileMetaData fields:
      1: version (i32)    = 2
      2: schema (list<SchemaElement>)
      3: num_rows (i64)
      4: row_groups (list<RowGroup>)
      6: created_by (string)
    """
    w = _ThriftWriter()
    w.i32(1, 2)
    w.list_struct(2, schema_elems)
    w.i64(3, num_rows)
    w.list_struct(4, row_groups)
    w.string(6, 'serif')
    return w.stop()


# ---------------------------------------------------------------------------
# Definition level encoding / decoding
# ---------------------------------------------------------------------------

def _finish_def_levels(packed: bytearray, nrows: int) -> bytes:
    """Wrap packed definition-level bits in Parquet's bit-packed run."""
    if nrows == 0:
        return _struct.pack('<I', 0)

    num_groups = (nrows + 7) // 8
    run_hdr = _varint_encode((num_groups << 1) | 1)
    encoded = run_hdr + bytes(packed)
    return _struct.pack('<I', len(encoded)) + encoded


def _encode_def_levels(null_flags: list) -> bytes:
    """
    Encode definition levels for a nullable column using RLE/bit-packing.

    serif uses a "null mask" convention: True = null.
    Parquet def_level convention:        1 = present, 0 = null.

    Layout: [4-byte LE length][run-header varint][packed bytes]
    bit_width = 1  (max def level = 1)
    """
    n = len(null_flags)
    packed = bytearray((n + 7) // 8)

    for i, is_null in enumerate(null_flags):
        if not is_null:
            # def_level = 1 (present): set the bit at position i
            packed[i >> 3] |= 1 << (i & 7)

    return _finish_def_levels(packed, n)


def _encode_mask_def_levels(mask: BitMask | None, nrows: int) -> bytes:
    """Encode definition levels from an Arrow-layout validity bitmap."""
    num_groups = (nrows + 7) // 8
    if mask is None:
        packed = bytearray(b'\xff' * num_groups)
    else:
        packed = bytearray(mask._buf)

    # Parquet ignores padding lanes, but the previous encoder emitted them as
    # zero. BitMask.from_size() uses 0xff in its final byte, so clear the high
    # padding bits to keep the writer's bytes stable.
    remaining = nrows & 7
    if remaining:
        packed[-1] &= (1 << remaining) - 1

    return _finish_def_levels(packed, nrows)


def _encode_storage_def_levels(storage) -> bytes:
    """Encode validity without materializing one bool per row."""
    marker = object()
    mask = getattr(storage, '_mask', marker)
    if mask is not marker:
        return _encode_mask_def_levels(mask, len(storage))

    # Fallback date/datetime columns and source Decimal columns use
    # TupleStorage, where None is inline instead of represented by BitMask.
    nrows = len(storage)
    packed = bytearray((nrows + 7) // 8)
    for i, value in enumerate(storage):
        if value is not None:
            packed[i >> 3] |= 1 << (i & 7)
    return _finish_def_levels(packed, nrows)


def _decode_def_levels(data, pos: int, nrows: int):
    """
    Decode RLE/bit-packed definition levels.

    Returns (null_flags: list[bool], pos_after_levels).
    null_flags[i] = True  → value at row i is null.
    """
    length = _struct.unpack_from('<I', data, pos)[0]
    pos += 4
    end = pos + length
    null_flags: list = []

    while pos < end and len(null_flags) < nrows:
        header, pos = _varint_decode(data, pos)

        if header & 1:
            # Bit-packed: header >> 1 = number of 8-value groups
            num_groups = header >> 1
            for _ in range(num_groups):
                if pos >= end:
                    break
                byte = data[pos]; pos += 1
                for bit in range(8):
                    if len(null_flags) < nrows:
                        # def_level == 0 → null
                        null_flags.append(((byte >> bit) & 1) == 0)
        else:
            # RLE: header >> 1 = count, next byte = value
            count = header >> 1
            if pos >= end:
                break
            value = data[pos]; pos += 1
            is_null = (value == 0)
            remaining = nrows - len(null_flags)
            null_flags.extend([is_null] * min(count, remaining))

    return null_flags, end  # jump past entire encoded block


# ---------------------------------------------------------------------------
# PLAIN value encoding
# ---------------------------------------------------------------------------

_EPOCH_ORD  = _date(1970, 1, 1).toordinal()
_EPOCH_DT   = _datetime(1970, 1, 1)


def _copy_valid_fixed_width(raw, width: int, mask: BitMask | None,
                            nrows: int) -> bytes:
    """Copy valid fixed-width lanes without decoding their scalar values."""
    if mask is None:
        return bytes(raw)

    encoded = bytearray()
    run_start = None
    for i in range(nrows):
        if not mask.is_null(i):
            if run_start is None:
                run_start = i
        elif run_start is not None:
            encoded.extend(raw[run_start * width:i * width])
            run_start = None
    if run_start is not None:
        encoded.extend(raw[run_start * width:nrows * width])
    return bytes(encoded)


def _encode_array_storage_plain(storage: ArrayStorage) -> bytes:
    """Encode an ArrayStorage from its native fixed-width data buffer."""
    raw = memoryview(storage._data).cast('B')
    return _copy_valid_fixed_width(
        raw, storage._data.itemsize, storage._mask, len(storage))


def _encode_string_storage_plain(storage: StringStorage) -> bytes:
    """Encode StringStorage from offsets and its existing UTF-8 buffer."""
    encoded = bytearray()
    raw = storage._buf
    offsets = storage._offsets
    mask = storage._mask
    for i in range(len(storage)):
        if mask is not None and mask.is_null(i):
            continue
        start = offsets[i]
        end = offsets[i + 1]
        encoded.extend(_struct.pack('<I', end - start))
        encoded.extend(raw[start:end])
    return bytes(encoded)


def _encode_bool_storage_plain(storage: BoolStorage) -> bytes:
    """Pack valid BoolStorage bytes directly into Parquet BOOLEAN bits."""
    encoded = bytearray()
    mask = storage._mask
    out_index = 0
    for i, value in enumerate(storage._data):
        if mask is not None and mask.is_null(i):
            continue
        if (out_index & 7) == 0:
            encoded.append(0)
        if value:
            encoded[-1] |= 1 << (out_index & 7)
        out_index += 1
    return bytes(encoded)


def _encode_temporal_storage_plain(storage) -> bytes:
    """Encode DATE / TIMESTAMP_MICROS straight from the epoch-tick buffer."""
    raw = memoryview(storage._ticks).cast('B')
    return _copy_valid_fixed_width(
        raw, storage._ticks.itemsize, storage._mask, len(storage))


def _encode_decimal_storage_plain(storage: DecimalStorage) -> bytes:
    """Encode decimal128 from its Parquet-compatible big-endian buffer."""
    return _copy_valid_fixed_width(
        storage._buf, 16, storage._mask, len(storage))


def _encode_object_storage_plain(storage, kind: type, col_name: str,
                                 decimal_scale: int = None) -> bytes:
    """Encode intentionally object-backed storage without value staging."""
    if kind is _date:
        days = _pyarray.array('i')
        for value in storage:
            if value is not None:
                days.append(value.toordinal() - _EPOCH_ORD)
        return days.tobytes()

    if kind is _datetime:
        micros = _pyarray.array('q')
        for value in storage:
            if value is None:
                continue
            delta = value - _EPOCH_DT
            micros.append(
                (delta.days * 86_400_000_000)
                + (delta.seconds * 1_000_000)
                + delta.microseconds
            )
        return micros.tobytes()

    if kind is _Decimal:
        encoded = bytearray()
        for value in storage:
            if value is None:
                continue
            unscaled = decimal_coefficient(value, decimal_scale)
            encoded.extend(unscaled.to_bytes(16, 'big', signed=True))
        return bytes(encoded)

    raise SerifTypeError(
        f"Column '{col_name}': unsupported type '{kind.__name__}' "
        "for object-backed Parquet PLAIN encoding"
    )


def _encode_storage_plain(storage, kind: type, col_name: str,
                          decimal_scale: int = None) -> bytes:
    """Dispatch a validated column to its physical-storage encoder."""
    if kind is object:
        # _col_parquet_type admits object columns only when every value is
        # None: a Null column carries definition levels and no values.
        return b''
    if kind in (int, float) and isinstance(storage, ArrayStorage):
        return _encode_array_storage_plain(storage)
    if kind is str and isinstance(storage, StringStorage):
        return _encode_string_storage_plain(storage)
    if kind is bool and isinstance(storage, BoolStorage):
        return _encode_bool_storage_plain(storage)
    if kind is _Decimal and isinstance(storage, DecimalStorage):
        return _encode_decimal_storage_plain(storage)
    if kind in (_date, _datetime) and isinstance(
            storage, (DateStorage, DatetimeStorage)):
        return _encode_temporal_storage_plain(storage)
    if isinstance(storage, TupleStorage) and kind in (
            _date, _datetime, _Decimal):
        return _encode_object_storage_plain(
            storage, kind, col_name, decimal_scale)

    raise SerifTypeError(
        f"Column '{col_name}': unsupported storage "
        f"'{type(storage).__name__}' for Parquet PLAIN encoding "
        f"of '{kind.__name__}'"
    )


def _validate_storage_plain(storage, kind: type,
                            decimal_scale: int = None) -> None:
    """Surface value-dependent encoding failures before opening the file."""
    if kind is _datetime and isinstance(storage, TupleStorage):
        for value in storage:
            if value is not None and (value.tzinfo is not None or value.fold):
                raise SerifTypeError(
                    "Parquet requires naive datetimes without fold=1. "
                    "Convert timezone-aware or ambiguous values explicitly."
                )
    if kind is not _Decimal or isinstance(storage, DecimalStorage):
        return

    for value in storage:
        if value is None:
            continue
        unscaled = decimal_coefficient(value, decimal_scale)
        unscaled.to_bytes(16, 'big', signed=True)


def _encode_plain(values: list, kind: type, col_name: str,
                   decimal_scale: int = None) -> bytes:
    """Encode an already-materialized non-null list as PLAIN bytes.

    Retained for synthetic-page helpers; the writer uses storage dispatch.
    """
    if not values:
        return b''

    if kind is bool:
        n = len(values)
        packed = bytearray((n + 7) // 8)
        for i, v in enumerate(values):
            if v:
                packed[i >> 3] |= 1 << (i & 7)
        return bytes(packed)

    if kind is int:
        # Values come from ArrayStorage('q') so are guaranteed i64-safe.
        import array as _array
        return _array.array('q', values).tobytes()

    if kind is float:
        import array as _array
        return _array.array('d', values).tobytes()

    if kind is str:
        parts = []
        for s in values:
            b = s.encode('utf-8')
            parts.append(_struct.pack('<I', len(b)))
            parts.append(b)
        return b''.join(parts)

    if kind is _date:
        import array as _array
        days = _array.array('i', [v.toordinal() - _EPOCH_ORD for v in values])
        return days.tobytes()

    if kind is _datetime:
        import array as _array

        def _micros(v):
            # Integer math on the timedelta components. total_seconds() is a
            # float and loses microsecond exactness once the magnitude gets
            # large (float64 spacing reaches 1µs within a few hundred years
            # of the epoch).
            d = v - _EPOCH_DT
            return (d.days * 86_400_000_000) + (d.seconds * 1_000_000) + d.microseconds

        us = _array.array('q', [_micros(v) for v in values])
        return us.tobytes()

    if kind is _Decimal:
        # Each value encodes as a 16-byte big-endian two's complement integer
        # (Parquet FIXED_LEN_BYTE_ARRAY DECIMAL, type_length=16).
        buf = bytearray()
        for val in values:
            unscaled = decimal_coefficient(val, decimal_scale)
            buf.extend(unscaled.to_bytes(16, 'big', signed=True))
        return bytes(buf)

    raise SerifTypeError(
        f"Column '{col_name}': unsupported type '{kind.__name__}' for Parquet PLAIN encoding"
    )


# ---------------------------------------------------------------------------
# PLAIN value decoding
# ---------------------------------------------------------------------------

def _decode_plain(data, pos: int, kind: type, phys_type: int,
                  count: int, conv_type=None):
    """
    Decode `count` non-null PLAIN-encoded values.
    Returns (values: list, new_pos).
    """
    if count == 0 and kind is int and phys_type == _T_INT64:
        return _pyarray.array('q'), pos
    if count == 0 and kind is float and phys_type == _T_DOUBLE:
        return _pyarray.array('d'), pos
    if count == 0:
        return [], pos

    if kind is bool:
        byte_count = (count + 7) // 8
        raw = data[pos:pos + byte_count]
        pos += byte_count
        values = [bool((raw[i >> 3] >> (i & 7)) & 1) for i in range(count)]
        return values, pos

    if kind is int:
        if phys_type == _T_INT32:
            size = count * 4
            values = list(_struct.unpack_from(f'<{count}i', data, pos))
            return values, pos + size
        else:  # INT64 — frombytes: direct memcpy, zero boxing
            size = count * 8
            a = _pyarray.array('q')
            a.frombytes(data[pos:pos + size])
            return a, pos + size

    if kind is float:
        if phys_type == _T_FLOAT:
            size = count * 4
            values = list(_struct.unpack_from(f'<{count}f', data, pos))
            return values, pos + size
        else:  # DOUBLE — frombytes: direct memcpy, zero boxing
            size = count * 8
            a = _pyarray.array('d')
            a.frombytes(data[pos:pos + size])
            return a, pos + size

    if kind is str:
        values = []
        for _ in range(count):
            length = _struct.unpack_from('<I', data, pos)[0]
            pos += 4
            values.append(bytes(data[pos:pos + length]).decode('utf-8'))
            pos += length
        return values, pos

    if kind is _date:
        size = count * 4
        days_list = _struct.unpack_from(f'<{count}i', data, pos)
        values = [_date.fromordinal(_EPOCH_ORD + d) for d in days_list]
        return values, pos + size

    if kind is _datetime:
        size = count * 8
        raw = _struct.unpack_from(f'<{count}q', data, pos)
        if conv_type == _CT_TIMESTAMP_MILLIS:
            # Milliseconds since epoch
            values = [_EPOCH_DT + _timedelta(milliseconds=ms) for ms in raw]
        else:
            # Microseconds since epoch (our default)
            values = [_EPOCH_DT + _timedelta(microseconds=us) for us in raw]
        return values, pos + size

    raise SerifTypeError(
        f"Unsupported Parquet physical type {phys_type} (kind={kind}) for PLAIN decoding"
    )


# ---------------------------------------------------------------------------
# Column type resolution
# ---------------------------------------------------------------------------

def _col_parquet_type(col, col_name: str):
    """
    Inspect a Vector column and return
    (phys_type, conv_type_or_None, rep_type, decimal_scale_or_None, decimal_precision_or_None).

    Raises SerifTypeError for unsupported or ambiguous types.
    """
    if isinstance(col, _Category):
        raise SerifTypeError(
            f"Column '{col_name}': categorical columns cannot be written to "
            "Parquet. Cast to plain strings with column.cast(str) first."
        )

    schema = col.schema()
    if schema is None:
        raise SerifTypeError(
            f"Column '{col_name}': cannot write untyped (empty) column to Parquet. "
            "The column must contain at least one non-None value so its type can be inferred."
        )

    kind = schema.kind
    rep  = _REP_OPTIONAL if schema.nullable else _REP_REQUIRED
    st   = col._storage

    if kind is bool:
        if not isinstance(st, BoolStorage):
            _raise_incompatible_parquet_storage(
                col_name, kind, st, 'BoolStorage')
        return _T_BOOLEAN, None, rep, None, None

    if kind is int:
        if not (isinstance(st, ArrayStorage) and st._data.typecode == 'q'):
            _raise_incompatible_parquet_storage(
                col_name,
                kind,
                st,
                "ArrayStorage('q') (64-bit); TupleStorage int values may "
                "exceed INT64 range",
            )
        return _T_INT64, None, rep, None, None

    if kind is float:
        if not (isinstance(st, ArrayStorage) and st._data.typecode == 'd'):
            _raise_incompatible_parquet_storage(
                col_name, kind, st, "ArrayStorage('d')")
        return _T_DOUBLE, None, rep, None, None

    if kind is str:
        if not isinstance(st, StringStorage):
            _raise_incompatible_parquet_storage(
                col_name, kind, st, 'StringStorage')
        return _T_BYTE_ARRAY, _CT_UTF8, rep, None, None

    if kind is _date:
        if not isinstance(st, (DateStorage, TupleStorage)):
            _raise_incompatible_parquet_storage(
                col_name, kind, st, 'DateStorage or TupleStorage')
        return _T_INT32, _CT_DATE, rep, None, None

    if kind is _datetime:
        if not isinstance(st, (DatetimeStorage, TupleStorage)):
            _raise_incompatible_parquet_storage(
                col_name, kind, st, 'DatetimeStorage or TupleStorage')
        return _T_INT64, _CT_TIMESTAMP_MICROS, rep, None, None

    if kind is _Decimal:
        if not isinstance(st, (DecimalStorage, TupleStorage)):
            _raise_incompatible_parquet_storage(
                col_name, kind, st, 'DecimalStorage or TupleStorage')
        if isinstance(st, DecimalStorage):
            scale     = st._scale
            precision = st._precision
        else:
            # TupleStorage: infer scale and precision without retaining a
            # second full-column collection of the existing Decimal objects.
            # Both are maxima over the known values, folded from their
            # identities (scale 0, precision 1). With no known values (zero
            # rows, or all None) the identity is the answer: decimal(1, 0).
            # No stored value depends on it, so there is nothing to refuse.
            scale = 0
            for value in st:
                if value is None:
                    continue
                if not value.is_finite():
                    raise SerifValueError(f"Column {col_name!r}: non-finite Decimal")
                exponent = value.as_tuple().exponent
                if exponent < 0:
                    scale = max(scale, -exponent)

            # Digits needed: significant digits + any extra scale padding
            precision = max(1, scale)
            for value in st:
                if value is None:
                    continue
                parts = value.as_tuple()
                precision = max(
                    precision,
                    len(parts.digits) + max(0, scale + parts.exponent),
                )
        return _T_FIXED_LEN_BYTE_ARRAY, _CT_DECIMAL, rep, scale, precision

    if kind is object:
        # A column of only None infers as object because there is no value
        # to type it, not because its types are mixed. Parquet has a type
        # for exactly this: Null, always OPTIONAL.
        if all(value is None for value in st):
            return _T_INT32, None, _REP_OPTIONAL, None, None
        raise SerifTypeError(
            f"Column '{col_name}': object (mixed-type) columns cannot be written to Parquet. "
            "Cast to a single homogeneous type first."
        )

    raise SerifTypeError(
        f"Column '{col_name}': unsupported type '{kind.__name__}' for Parquet. "
        "Supported: bool, int (ArrayStorage 'q'), float, str, date, datetime, Decimal."
    )


def _raise_incompatible_parquet_storage(
        col_name: str, kind: type, storage, expected: str) -> None:
    """Reject dtype/storage pairs that the physical encoder cannot consume."""
    raise SerifTypeError(
        f"Column '{col_name}': {kind.__name__} columns must be backed by "
        f"{expected} to write to Parquet, not {type(storage).__name__}."
    )


# ---------------------------------------------------------------------------
# write_parquet
# ---------------------------------------------------------------------------

def write_parquet(table, path: str) -> None:
    """
    Write a Table to a Parquet file (PLAIN encoding, UNCOMPRESSED).

    Parameters
    ----------
    table : Table
    path  : str | path-like

    Raises
    ------
    SerifTypeError
        If any column has an unsupported type (mixed-type object, complex,
        etc.) or if an int column is not backed by ArrayStorage('q'). An
        object column whose values are all None is not refused: it is
        written as the Null logical type.
    """
    from ..table import Table as _Table
    if not isinstance(table, _Table):
        raise SerifTypeError("write_parquet expects a Table")

    path = _os.path.abspath(_os.fspath(path))
    nrows = len(table)
    ncols = len(table._storage)

    if ncols == 0:
        _write_through_temporary_sibling(
            path,
            lambda temporary_path: _write_empty_parquet(
                temporary_path, nrows),
        )
        return

    # ------------------------------------------------------------------
    # 1. Validate all columns up front (fail before touching the file)
    # ------------------------------------------------------------------
    col_infos = []
    for idx, col in enumerate(table._storage):
        name = col._name if col._name is not None else f'col_{idx}'
        phys, conv, rep, dec_scale, dec_prec = _col_parquet_type(col, name)
        col_infos.append({
            'col':               col,
            'name':              name,
            'phys_type':         phys,
            'conv_type':         conv,
            'rep_type':          rep,
            'nullable':          rep == _REP_OPTIONAL,
            'kind':              col.schema().kind,
            'decimal_scale':     dec_scale,
            'decimal_precision': dec_prec,
        })

    # Preserve the established validation order: every column's type is
    # checked before any value-dependent encoding error can surface.
    for info in col_infos:
        if info['kind'] is _Decimal:
            precision = info['decimal_precision']
            if precision > 38:
                raise OverflowError(f"Column {info['name']!r}: Decimal too big for decimal128")
            if not 0 <= info['decimal_scale'] <= precision or precision < 1:
                raise SerifValueError(f"Column {info['name']!r}: invalid Decimal scale or precision")
        _validate_storage_plain(
            info['col']._storage,
            info['kind'],
            info.get('decimal_scale'),
        )

    # ------------------------------------------------------------------
    # 2. Build schema metadata before touching the destination
    # ------------------------------------------------------------------
    schema_elems = [
        _enc_schema_element(
            'schema', None, None, _REP_REQUIRED, num_children=ncols)
    ]
    for info in col_infos:
        if info['kind'] is object:
            schema_elems.append(_enc_null_schema_element(info['name']))
        elif info['kind'] is _Decimal:
            schema_elems.append(
                _enc_decimal_schema_element(
                    info['name'],
                    info['rep_type'],
                    info['decimal_scale'],
                    info['decimal_precision'],
                )
            )
        else:
            schema_elems.append(
                _enc_schema_element(
                    info['name'],
                    info['phys_type'],
                    info['conv_type'],
                    info['rep_type'],
                )
            )

    _write_through_temporary_sibling(
        path,
        lambda temporary_path: _write_parquet_file(
            temporary_path, col_infos, schema_elems, nrows),
    )


def _write_through_temporary_sibling(path: str, write_file) -> None:
    """Write beside ``path`` and atomically replace it only after success."""
    directory = _os.path.dirname(path)
    descriptor, temporary_path = _tempfile.mkstemp(
        dir=directory,
        prefix='.serif-',
        suffix='.parquet.tmp',
    )
    _os.close(descriptor)

    try:
        write_file(temporary_path)
        _os.replace(temporary_path, path)
    except BaseException:
        try:
            _os.unlink(temporary_path)
        except FileNotFoundError:
            pass
        raise


def _write_parquet_file(path: str, col_infos, schema_elems, nrows: int) -> None:
    """Stream validated columns to one complete Parquet file."""
    page_records = []
    with open(path, 'wb') as f:
        f.write(_MAGIC)
        file_offset = len(_MAGIC)

        for info in col_infos:
            col      = info['col']
            kind     = info['kind']
            nullable = info['nullable']
            n        = len(col)

            # Encode PLAIN values directly from physical storage.
            value_bytes = _encode_storage_plain(
                col._storage,
                kind,
                info['name'],
                info.get('decimal_scale'),
            )

            # Build page body: [def_levels?][value_bytes]
            if nullable:
                page_body = (
                    _encode_storage_def_levels(col._storage)
                    + value_bytes
                )
            else:
                page_body = value_bytes

            uncompressed = len(page_body)
            dph = _enc_data_page_header(n)
            ph = _enc_page_header(uncompressed, uncompressed, dph)
            full_page = ph + page_body
            total_size = len(full_page)
            page_offset = file_offset

            f.write(full_page)
            file_offset += total_size

            page_records.append({
                'name':              info['name'],
                'phys_type':         info['phys_type'],
                'conv_type':         info['conv_type'],
                'nullable':          nullable,
                'data_page_offset':  page_offset,
                'num_values':        n,
                'total_size':        total_size,
            })
            del value_bytes, page_body, full_page

        col_chunk_bytes = []
        total_rg_bytes = 0
        for record in page_records:
            meta = _enc_column_metadata(
                phys_type=record['phys_type'],
                conv_type=record['conv_type'],
                col_name=record['name'],
                codec=_CODEC_UNCOMPRESSED,
                num_values=record['num_values'],
                total_uncompressed=record['total_size'],
                total_compressed=record['total_size'],
                data_page_offset=record['data_page_offset'],
                nullable=record['nullable'],
            )
            chunk = _enc_column_chunk(
                meta, record['data_page_offset'])
            col_chunk_bytes.append(chunk)
            total_rg_bytes += record['total_size']

        rg = _enc_row_group(col_chunk_bytes, total_rg_bytes, nrows)
        footer = _enc_file_metadata(schema_elems, [rg], nrows)
        f.write(footer)
        f.write(_struct.pack('<I', len(footer)))
        f.write(_MAGIC)


def _write_empty_parquet(path: str, nrows: int) -> None:
    """Write a valid Parquet file with zero columns."""
    schema_elems = [
        _enc_schema_element('schema', None, None, _REP_REQUIRED, num_children=0)
    ]
    footer = _enc_file_metadata(schema_elems, [], nrows)
    buf = bytearray(_MAGIC)
    buf.extend(footer)
    buf.extend(_struct.pack('<I', len(footer)))
    buf.extend(_MAGIC)
    with open(path, 'wb') as f:
        f.write(buf)


# ---------------------------------------------------------------------------
# Thrift struct parsers for reading
# ---------------------------------------------------------------------------

def _parse_list(data, pos: int, elem_parser):
    """
    Parse a Thrift compact list.
    elem_parser(data, pos) → (item, new_pos)
    """
    _, count, pos = _list_header(data, pos)
    items = []
    for _ in range(count):
        item, pos = elem_parser(data, pos)
        items.append(item)
    return items, pos


def _parse_list_i32(data, pos: int):
    _, count, pos = _list_header(data, pos)
    vals = []
    for _ in range(count):
        v, pos = _dec_i32(data, pos)
        vals.append(v)
    return vals, pos


def _parse_list_str(data, pos: int):
    _, count, pos = _list_header(data, pos)
    vals = []
    for _ in range(count):
        s, pos = _dec_str(data, pos)
        vals.append(s)
    return vals, pos


# -- LogicalType (SchemaElement field 10) --

def _parse_timestamp_unit(data, pos: int):
    """
    TimestampType{1: bool isAdjustedToUTC, 2: TimeUnit unit}. TimeUnit is a
    union of EMPTY structs, so the inner field id IS the unit
    (1=MILLIS, 2=MICROS, 3=NANOS).
    """
    unit = adjusted = None
    last = 0
    while True:
        b = data[pos]; pos += 1
        if b == 0:
            break
        tc    = b & 0x0F
        delta = (b >> 4) & 0x0F
        fid   = (last + delta) if delta else None
        if fid is None:
            fid, pos = _dec_i32(data, pos)
        last = fid
        if fid == 1 and tc in (_TC_BOOL_TRUE, _TC_BOOL_FALSE):
            adjusted = tc == _TC_BOOL_TRUE
        elif fid == 2 and tc == _TC_STRUCT:
            inner_last = 0
            while True:
                ib = data[pos]; pos += 1
                if ib == 0:
                    break
                itc    = ib & 0x0F
                idelta = (ib >> 4) & 0x0F
                ifid   = (inner_last + idelta) if idelta else None
                if ifid is None:
                    ifid, pos = _dec_i32(data, pos)
                inner_last = ifid
                unit = ifid
                pos = _skip_field(data, pos, itc)
        else:
            pos = _skip_field(data, pos, tc)
    return unit, adjusted, pos


def _parse_logical_type(data, pos: int):
    """
    SchemaElement.logicalType is a Thrift union of structs — exactly one
    field is present, and its field id says WHICH logical type this is.
    Payload structs are skipped, except TIMESTAMP's, whose unit changes how
    INT64 values decode.

    Returns ({'fid': int|None, 'timestamp_unit': int|None}, new_pos).
    """
    r = {'fid': None, 'timestamp_unit': None}
    last = 0
    while True:
        b = data[pos]; pos += 1
        if b == 0:
            break
        tc    = b & 0x0F
        delta = (b >> 4) & 0x0F
        fid   = (last + delta) if delta else None
        if fid is None:
            fid, pos = _dec_i32(data, pos)
        last = fid
        r['fid'] = fid
        if fid == _LT_TIMESTAMP and tc == _TC_STRUCT:
            r['timestamp_unit'], r['adjusted'], pos = _parse_timestamp_unit(data, pos)
        else:
            pos = _skip_field(data, pos, tc)
    return r, pos


# -- SchemaElement --

def _parse_schema_element(data, pos: int):
    r = {'type': None, 'type_length': None, 'repetition_type': None, 'name': None,
         'num_children': None, 'converted_type': None, 'scale': None, 'precision': None,
         'logical_type': None}
    last = 0
    while True:
        b = data[pos]; pos += 1
        if b == 0:
            break
        tc    = b & 0x0F
        delta = (b >> 4) & 0x0F
        fid   = (last + delta) if delta else None
        if fid is None:
            fid, pos = _dec_i32(data, pos)
        last = fid
        if   fid == 1  and tc == _TC_I32:    r['type'],            pos = _dec_i32(data, pos)
        elif fid == 2  and tc == _TC_I32:    r['type_length'],     pos = _dec_i32(data, pos)
        elif fid == 3  and tc == _TC_I32:    r['repetition_type'], pos = _dec_i32(data, pos)
        elif fid == 4  and tc == _TC_BINARY: r['name'],            pos = _dec_str(data, pos)
        elif fid == 5  and tc == _TC_I32:    r['num_children'],    pos = _dec_i32(data, pos)
        elif fid == 6  and tc == _TC_I32:    r['converted_type'],  pos = _dec_i32(data, pos)
        elif fid == 7  and tc == _TC_I32:    r['scale'],           pos = _dec_i32(data, pos)
        elif fid == 8  and tc == _TC_I32:    r['precision'],       pos = _dec_i32(data, pos)
        elif fid == 10 and tc == _TC_STRUCT: r['logical_type'],    pos = _parse_logical_type(data, pos)
        else: pos = _skip_field(data, pos, tc)
    return r, pos


# -- ColumnMetaData --

def _parse_column_metadata(data, pos: int):
    r = {
        'type': None, 'encodings': [], 'path_in_schema': [],
        'codec': _CODEC_UNCOMPRESSED, 'num_values': 0,
        'total_uncompressed_size': 0, 'total_compressed_size': 0,
        'data_page_offset': 0, 'dictionary_page_offset': None,
    }
    last = 0
    while True:
        b = data[pos]; pos += 1
        if b == 0:
            break
        tc    = b & 0x0F
        delta = (b >> 4) & 0x0F
        fid   = (last + delta) if delta else None
        if fid is None:
            fid, pos = _dec_i32(data, pos)
        last = fid
        if   fid == 1  and tc == _TC_I32:  r['type'],                    pos = _dec_i32(data, pos)
        elif fid == 2  and tc == _TC_LIST:  r['encodings'],               pos = _parse_list_i32(data, pos)
        elif fid == 3  and tc == _TC_LIST:  r['path_in_schema'],          pos = _parse_list_str(data, pos)
        elif fid == 4  and tc == _TC_I32:  r['codec'],                    pos = _dec_i32(data, pos)
        elif fid == 5  and tc == _TC_I64:  r['num_values'],               pos = _dec_i64(data, pos)
        elif fid == 6  and tc == _TC_I64:  r['total_uncompressed_size'],  pos = _dec_i64(data, pos)
        elif fid == 7  and tc == _TC_I64:  r['total_compressed_size'],    pos = _dec_i64(data, pos)
        elif fid == 9  and tc == _TC_I64:  r['data_page_offset'],         pos = _dec_i64(data, pos)
        elif fid == 11 and tc == _TC_I64:  r['dictionary_page_offset'],   pos = _dec_i64(data, pos)
        else: pos = _skip_field(data, pos, tc)
    return r, pos


# -- ColumnChunk --

def _parse_column_chunk(data, pos: int):
    r = {'file_offset': 0, 'meta_data': None}
    last = 0
    while True:
        b = data[pos]; pos += 1
        if b == 0:
            break
        tc    = b & 0x0F
        delta = (b >> 4) & 0x0F
        fid   = (last + delta) if delta else None
        if fid is None:
            fid, pos = _dec_i32(data, pos)
        last = fid
        if   fid == 2 and tc == _TC_I64:    r['file_offset'], pos = _dec_i64(data, pos)
        elif fid == 3 and tc == _TC_STRUCT:  r['meta_data'],   pos = _parse_column_metadata(data, pos)
        else: pos = _skip_field(data, pos, tc)
    return r, pos


# -- RowGroup --

def _parse_row_group(data, pos: int):
    r = {'columns': [], 'total_byte_size': 0, 'num_rows': 0}
    last = 0
    while True:
        b = data[pos]; pos += 1
        if b == 0:
            break
        tc    = b & 0x0F
        delta = (b >> 4) & 0x0F
        fid   = (last + delta) if delta else None
        if fid is None:
            fid, pos = _dec_i32(data, pos)
        last = fid
        if   fid == 1 and tc == _TC_LIST:
            r['columns'], pos = _parse_list(data, pos, _parse_column_chunk)
        elif fid == 2 and tc == _TC_I64: r['total_byte_size'], pos = _dec_i64(data, pos)
        elif fid == 3 and tc == _TC_I64: r['num_rows'],        pos = _dec_i64(data, pos)
        else: pos = _skip_field(data, pos, tc)
    return r, pos


# -- FileMetaData --

def _parse_file_metadata(data, pos: int):
    r = {'version': None, 'schema': [], 'num_rows': 0, 'row_groups': []}
    last = 0
    while True:
        b = data[pos]; pos += 1
        if b == 0:
            break
        tc    = b & 0x0F
        delta = (b >> 4) & 0x0F
        fid   = (last + delta) if delta else None
        if fid is None:
            fid, pos = _dec_i32(data, pos)
        last = fid
        if   fid == 1 and tc == _TC_I32:
            r['version'],    pos = _dec_i32(data, pos)
        elif fid == 2 and tc == _TC_LIST:
            r['schema'],     pos = _parse_list(data, pos, _parse_schema_element)
        elif fid == 3 and tc == _TC_I64:
            r['num_rows'],   pos = _dec_i64(data, pos)
        elif fid == 4 and tc == _TC_LIST:
            r['row_groups'], pos = _parse_list(data, pos, _parse_row_group)
        else:
            pos = _skip_field(data, pos, tc)
    return r, pos


# -- PageHeader --

def _parse_data_page_header(data, pos: int):
    r = {'num_values': 0, 'encoding': _ENC_PLAIN,
         'definition_level_encoding': _ENC_RLE,
         'repetition_level_encoding': _ENC_RLE}
    last = 0
    while True:
        b = data[pos]; pos += 1
        if b == 0:
            break
        tc    = b & 0x0F
        delta = (b >> 4) & 0x0F
        fid   = (last + delta) if delta else None
        if fid is None:
            fid, pos = _dec_i32(data, pos)
        last = fid
        if   fid == 1 and tc == _TC_I32: r['num_values'],                   pos = _dec_i32(data, pos)
        elif fid == 2 and tc == _TC_I32: r['encoding'],                      pos = _dec_i32(data, pos)
        elif fid == 3 and tc == _TC_I32: r['definition_level_encoding'],     pos = _dec_i32(data, pos)
        elif fid == 4 and tc == _TC_I32: r['repetition_level_encoding'],     pos = _dec_i32(data, pos)
        else: pos = _skip_field(data, pos, tc)
    return r, pos


def _parse_page_header(data, pos: int):
    r = {'type': None, 'uncompressed_page_size': 0,
         'compressed_page_size': 0, 'data_page_header': None}
    last = 0
    while True:
        b = data[pos]; pos += 1
        if b == 0:
            break
        tc    = b & 0x0F
        delta = (b >> 4) & 0x0F
        fid   = (last + delta) if delta else None
        if fid is None:
            fid, pos = _dec_i32(data, pos)
        last = fid
        if   fid == 1 and tc == _TC_I32:    r['type'],                  pos = _dec_i32(data, pos)
        elif fid == 2 and tc == _TC_I32:    r['uncompressed_page_size'], pos = _dec_i32(data, pos)
        elif fid == 3 and tc == _TC_I32:    r['compressed_page_size'],   pos = _dec_i32(data, pos)
        elif fid == 5 and tc == _TC_STRUCT: r['data_page_header'],       pos = _parse_data_page_header(data, pos)
        else: pos = _skip_field(data, pos, tc)
    return r, pos


# ---------------------------------------------------------------------------
# Schema element → Python type
# ---------------------------------------------------------------------------

_PHYS_TO_KIND = {
    _T_BOOLEAN:    bool,
    _T_INT32:      int,
    _T_INT64:      int,
    _T_FLOAT:      float,
    _T_DOUBLE:     float,
    _T_BYTE_ARRAY: str,
}

_CONV_TO_KIND = {
    _CT_UTF8:             str,
    _CT_DATE:             _date,
    _CT_TIMESTAMP_MILLIS: _datetime,
    _CT_TIMESTAMP_MICROS: _datetime,
    11: int, 12: int,                     # UINT_8 / UINT_16 — fit their
                                          # physical INT32 without sign issues
    15: int, 16: int, 17: int, 18: int,   # INT_8 .. INT_64
}

# ConvertedType codes the reader refuses: decoding any of these as raw
# physical values yields plausible-looking WRONG numbers (a DECIMAL's
# unscaled int, a UINT_64's sign-flipped negatives). Names for the error.
_CT_UNSUPPORTED = {
    1: 'MAP', 2: 'MAP_KEY_VALUE', 3: 'LIST', 4: 'ENUM',
    7: 'TIME_MILLIS', 8: 'TIME_MICROS', 13: 'UINT_32', 14: 'UINT_64',
    19: 'JSON', 20: 'BSON', 21: 'INTERVAL',
}


def _elem_to_kind(elem: dict):
    """
    Returns (kind, phys_type, conv_type). conv_type may be synthesized from
    the logical type (TIMESTAMP unit) so the decoder picks the right scale.

    Raises SerifTypeError for any annotation the reader can't decode
    faithfully — falling back to raw physical values would be a silent
    misread, and serif pukes instead.
    """
    name = elem.get('name')
    phys = elem.get('type')
    conv = elem.get('converted_type')
    lt   = elem.get('logical_type')

    if phys is None:
        raise SerifTypeError(
            f"Schema element '{name}' is a group (no physical type); "
            "nested schemas are not supported."
        )

    if lt and lt.get('fid') == _LT_TIMESTAMP:
        # Logical annotations take precedence over legacy ConvertedType.
        if lt.get('adjusted') is not False:
            raise SerifTypeError(
                f"Column {name!r}: UTC-adjusted or unspecified TIMESTAMP "
                "cannot be read as naive datetime."
            )
        conv = None

    if conv is not None:
        if conv == _CT_DECIMAL:
            # DECIMAL: phys must be FIXED_LEN_BYTE_ARRAY (16 bytes = decimal128).
            # scale and precision live in the SchemaElement fields 7 and 8.
            if elem.get('type') != _T_FIXED_LEN_BYTE_ARRAY or elem.get('type_length') != 16:
                raise SerifTypeError(
                    f"Column '{name}': DECIMAL with physical type other than "
                    "FIXED_LEN_BYTE_ARRAY(16) is not supported (received "
                    f"type={elem.get('type')}, type_length={elem.get('type_length')}). "
                    "Only decimal128 (precision ≤ 38) columns can be read."
                )
            return _Decimal, _T_FIXED_LEN_BYTE_ARRAY, _CT_DECIMAL
        kind = _CONV_TO_KIND.get(conv)
        if kind is None:
            label = _CT_UNSUPPORTED.get(conv, f'code {conv}')
            raise SerifTypeError(
                f"Column '{name}': unsupported Parquet converted type {label}; "
                f"decoding it as raw physical values would be silently wrong. "
                f"Cannot read this column."
            )
        return kind, phys, conv

    if lt is not None and lt.get('fid') is not None:
        fid = lt['fid']
        if fid == _LT_STRING:
            return str, phys, _CT_UTF8
        if fid == 6:  # DATE
            return _date, phys, _CT_DATE
        if fid == _LT_NULL:
            # Every value is null; the physical type is a placeholder.
            # Surfaces as the all-None object column Vector([None] * n) is.
            return object, phys, None
        if fid == _LT_TIMESTAMP:
            unit = lt.get('timestamp_unit')
            if unit == _TU_MILLIS:
                return _datetime, phys, _CT_TIMESTAMP_MILLIS
            if unit == _TU_MICROS:
                return _datetime, phys, _CT_TIMESTAMP_MICROS
            raise SerifTypeError(
                f"Column '{name}': TIMESTAMP(NANOS) is not supported — Python "
                f"datetimes hold microseconds, and truncating nanoseconds "
                f"would silently change the data. Re-write the file with "
                f"microsecond timestamps."
            )
        label = _LT_NAMES.get(fid, f'id {fid}')
        raise SerifTypeError(
            f"Column '{name}': unsupported Parquet logical type {label}; "
            f"decoding it as raw physical values would be silently wrong. "
            f"Cannot read this column."
        )

    kind = _PHYS_TO_KIND.get(phys)
    if kind is None:
        raise SerifTypeError(
            f"Column '{name}': unsupported Parquet physical type {phys}. "
            "Cannot read this column."
        )
    return kind, phys, conv


# ---------------------------------------------------------------------------
# Page decompression
# ---------------------------------------------------------------------------

def _inflate(page_bytes: bytes, wbits: int, size: int) -> bytes:
    """Decompress at most size + 1 bytes — one past the declared size is
    enough to tell an honest page from a decompression bomb, and keeps
    max_length off 0 (which zlib reads as "unlimited")."""
    import zlib
    d = zlib.decompressobj(wbits)
    out = d.decompress(page_bytes, size + 1)
    if len(out) <= size and not d.eof:
        raise zlib.error("incomplete or truncated stream")
    return out


def _decompress(page_bytes: bytes, codec: int, col_name: str,
                uncompressed_size: int) -> bytes:
    if codec == _CODEC_UNCOMPRESSED:
        return page_bytes
    if codec == _CODEC_GZIP:
        import zlib
        if uncompressed_size < 0:
            raise SerifValueError(
                f"Column '{col_name}': corrupt page header "
                f"(uncompressed size {uncompressed_size})")
        try:
            # wbits=47 = auto-detect gzip or zlib
            out = _inflate(page_bytes, 47, uncompressed_size)
        except zlib.error:
            try:
                out = _inflate(page_bytes, 15, uncompressed_size)
            except zlib.error as exc:
                raise SerifValueError(
                    f"Column '{col_name}': corrupt GZIP page") from exc
        # The header's uncompressed size is authoritative (Arrow rejects a
        # mismatch too); checking it also caps what a small page can expand to.
        if len(out) != uncompressed_size:
            raise SerifValueError(
                f"Column '{col_name}': GZIP page does not decompress to its "
                f"declared {uncompressed_size} bytes")
        return out
    if codec == _CODEC_SNAPPY:
        raise SerifValueError(
            f"Column '{col_name}': Snappy-compressed Parquet requires the "
            "'python-snappy' package. This reader supports UNCOMPRESSED (0) "
            "and GZIP (2) only."
        )
    raise SerifValueError(
        f"Column '{col_name}': unsupported compression codec {codec}. "
        "This reader supports UNCOMPRESSED (0) and GZIP (2) only."
    )


# ---------------------------------------------------------------------------
# Column chunk reader
# ---------------------------------------------------------------------------

def _decode_array_raw(page_values: _pyarray.array,
                      null_flags) -> ArrayStorage:
    """Combine packed PLAIN values and definition levels without boxing.

    PLAIN omits physical values at null positions. ArrayStorage keeps a
    fixed-width sentinel in those lanes, covered by its validity bitmap.
    """
    if null_flags is None:
        return ArrayStorage(page_values, None)

    # An optional page need not contain a null. Its decoded packed array is
    # already final-form storage, so retain it directly.
    if len(page_values) == len(null_flags):
        return ArrayStorage(page_values, None)

    data = _pyarray.array(page_values.typecode)
    validity = _BitMaskBuilder()
    raw_index = 0
    for is_null in null_flags:
        if is_null:
            data.append(0)
        else:
            if raw_index >= len(page_values):
                raise SerifValueError(
                    "Definition levels describe more present values than "
                    "the PLAIN page contains")
            data.append(page_values[raw_index])
            raw_index += 1
        validity.append(is_null)

    if raw_index != len(page_values):
        raise SerifValueError(
            "PLAIN page contains more values than its definition levels "
            "describe")
    return ArrayStorage(data, validity.finish())


def _decode_temporal_raw(page_body: bytes, body_pos: int, null_flags,
                         non_null_count: int, kind: type, phys_type: int,
                         conv_type, col_name: str):
    """Wrap PLAIN DATE / TIMESTAMP page values as epoch ticks without boxing.

    The page's INT32 days / INT64 micros ARE the storage ticks; millisecond
    timestamps scale by 1000 first. Ticks outside Python's date range raise
    here, at load, rather than when some later read tries to box them.
    """
    storage_class = DateStorage if kind is _date else DatetimeStorage
    raw = _pyarray.array('i' if phys_type == _T_INT32 else 'q')
    size = non_null_count * raw.itemsize
    if len(page_body) - body_pos < size:
        raise SerifValueError(
            f"Column '{col_name}': PLAIN page holds fewer values than its "
            "header describes")
    raw.frombytes(page_body[body_pos:body_pos + size])

    scale = 1000 if conv_type == _CT_TIMESTAMP_MILLIS else 1
    if raw and (min(raw) * scale < storage_class._MIN_TICK
                or max(raw) * scale > storage_class._MAX_TICK):
        raise SerifValueError(
            f"Column '{col_name}': {kind.__name__} value out of Python's "
            "range (years 1-9999); it cannot be read as a "
            f"{kind.__name__}.")

    if raw.typecode != storage_class._TYPECODE or scale != 1:
        raw = _pyarray.array(
            storage_class._TYPECODE, (value * scale for value in raw))
    storage = _decode_array_raw(raw, null_flags)
    return storage_class(storage._data, storage._mask)


def _decode_str_raw(page_body: bytes, body_pos: int,
                    null_flags, non_null_count: int) -> StringStorage:
    """
    Build a StringStorage directly from PLAIN BYTE_ARRAY page data.

    PLAIN BYTE_ARRAY format:  [4-byte LE length][utf-8 bytes] repeated.
    We scan the length prefixes to build the offset array and copy raw bytes
    into a contiguous buffer — zero .decode() calls.  Strings are decoded
    lazily only when StringStorage.__getitem__ is called.
    """
    buf_parts: list = []
    partial_offs: list = [0]   # byte offsets for the non-null values only
    pos = body_pos

    for _ in range(non_null_count):
        length = _struct.unpack_from('<I', page_body, pos)[0]
        pos += 4
        buf_parts.append(page_body[pos:pos + length])
        partial_offs.append(partial_offs[-1] + length)
        pos += length

    raw_buf = b''.join(buf_parts)

    if null_flags is None:
        # Non-nullable: partial_offs IS the full offset array
        return StringStorage.from_raw(raw_buf, _pyarray.array('I', partial_offs), None)

    # Nullable: expand partial_offs to cover every position (including nulls).
    # Null positions get a zero-length entry (duplicate offset).
    from .._vector.nullable import BitMask
    full_offs = [0]
    null_list = []
    has_nulls = False
    raw_idx   = 0

    for is_null in null_flags:
        if is_null:
            has_nulls = True
            null_list.append(True)
            full_offs.append(full_offs[-1])   # zero advance
        else:
            null_list.append(False)
            seg_len = partial_offs[raw_idx + 1] - partial_offs[raw_idx]
            full_offs.append(full_offs[-1] + seg_len)
            raw_idx += 1

    mask = BitMask.from_iterable(null_list) if has_nulls else None
    return StringStorage.from_raw(raw_buf, _pyarray.array('I', full_offs), mask)


def _decode_decimal_raw(page_body: bytes, body_pos: int,
                         null_flags, non_null_count: int,
                         scale: int, precision: int) -> DecimalStorage:
    """
    Build a DecimalStorage from PLAIN FIXED_LEN_BYTE_ARRAY page data.

    Each non-null value is exactly 16 bytes, big-endian two's complement —
    Parquet DECIMAL native format matches DecimalStorage._buf directly.
    """
    from .._vector.nullable import BitMask

    non_null_bytes = bytes(page_body[body_pos:body_pos + non_null_count * 16])

    if null_flags is None:
        return DecimalStorage.from_raw_be(non_null_bytes, scale, precision, None)

    # Expand: insert 16 zero bytes at each null position so _buf[i*16:(i+1)*16]
    # is always a valid (if sentinel) address regardless of nullability.
    buf       = bytearray()
    null_list: list[bool] = []
    has_nulls = False
    raw_idx   = 0

    for is_null in null_flags:
        if is_null:
            has_nulls = True
            null_list.append(True)
            buf.extend(b'\x00' * 16)
        else:
            buf.extend(non_null_bytes[raw_idx * 16:(raw_idx + 1) * 16])
            null_list.append(False)
            raw_idx += 1

    mask = BitMask.from_iterable(null_list) if has_nulls else None
    return DecimalStorage(buf, scale, precision, mask)


def _decode_bool_raw(page_body: bytes, body_pos: int,
                     null_flags, non_null_count: int) -> BoolStorage:
    """
    Build a BoolStorage directly from PLAIN BOOLEAN page data.

    PLAIN BOOLEAN is bit-packed LSB-first — one unpack pass writes 0/1
    bytes straight into the storage buffer, no interned-bool boxing.
    """
    from .._vector.nullable import BitMask

    bits = page_body[body_pos:body_pos + (non_null_count + 7) // 8]
    # The value count is a header claim; the packed bits are what the page
    # holds. Check before allocating so a tiny page can't demand gigabytes.
    if len(bits) * 8 < non_null_count:
        raise IndexError(
            f"BOOLEAN page claims {non_null_count} values; "
            f"{len(bits)} bytes of bits remain")

    if null_flags is None:
        data = bytearray(non_null_count)
        for i in range(non_null_count):
            data[i] = (bits[i >> 3] >> (i & 7)) & 1
        return BoolStorage(data, None)

    # Nullable: non-null bits unpack in order into their positions; null
    # positions keep the 0 sentinel and are covered by the mask.
    data      = bytearray(len(null_flags))
    raw_idx   = 0
    has_nulls = False
    for pos, is_null in enumerate(null_flags):
        if is_null:
            has_nulls = True
        else:
            data[pos] = (bits[raw_idx >> 3] >> (raw_idx & 7)) & 1
            raw_idx += 1
    mask = BitMask.from_iterable(null_flags) if has_nulls else None
    return BoolStorage(data, mask)


def _combine_decoded_parts(parts):
    """Combine completed decoded parts once, preserving physical storage."""
    if not parts:
        return []
    if len(parts) == 1:
        return parts[0]

    for storage_type in (
            ArrayStorage, BoolStorage, StringStorage, DecimalStorage,
            DateStorage, DatetimeStorage):
        if all(isinstance(part, storage_type) for part in parts):
            return concatenate_storages(parts)

    if all(isinstance(part, _pyarray.array) for part in parts):
        result = parts[0]
        typecode = result.typecode
        for part in parts[1:]:
            if part.typecode != typecode:
                raise RuntimeError(
                    "Parquet decoder produced mixed packed array types")
            result.extend(part)
        return result

    if all(isinstance(part, list) for part in parts):
        result = []
        for part in parts:
            result.extend(part)
        return result

    raise RuntimeError(
        "Parquet decoder produced mixed physical representations: "
        + ", ".join(type(part).__name__ for part in parts))


def _empty_chunk_result(kind, phys_type, is_optional,
                        decimal_scale=None, decimal_precision=None):
    """Return the physical representation used by non-empty peer chunks."""
    if kind is str:
        return StringStorage.from_raw(
            b'', _pyarray.array('I', [0]), None)
    if kind is bool:
        return BoolStorage(bytearray(), None)
    if kind is _Decimal:
        return DecimalStorage(
            bytearray(), decimal_scale, decimal_precision, None)
    if kind is _date:
        return DateStorage(_pyarray.array(DateStorage._TYPECODE), None)
    if kind is _datetime:
        return DatetimeStorage(
            _pyarray.array(DatetimeStorage._TYPECODE), None)
    if kind is int and phys_type == _T_INT64:
        data = _pyarray.array('q')
        return ArrayStorage(data, None) if is_optional else data
    if kind is float and phys_type == _T_DOUBLE:
        data = _pyarray.array('d')
        return ArrayStorage(data, None) if is_optional else data
    return []


def _read_column_chunk(file_data, cm: dict, kind: type, phys_type: int,
                        conv_type, is_optional: bool, col_name: str,
                        decimal_scale: int = None,
                        decimal_precision: int = None):
    """
    Read all data pages for one column chunk.
    Returns canonical storage where a physical fast path exists, otherwise a
    flat list (None at null positions for optional columns).
    """
    codec          = cm.get('codec', _CODEC_UNCOMPRESSED)
    num_values     = cm['num_values']
    data_page_off  = cm['data_page_offset']

    # If the file has a dictionary page it sits before data_page_offset;
    # starting from data_page_offset skips it implicitly.
    pos = data_page_off

    page_results = []
    remaining = num_values

    while remaining > 0:
        ph, pos = _parse_page_header(file_data, pos)

        page_type        = ph['type']
        compressed_size  = ph['compressed_page_size']
        dph              = ph.get('data_page_header') or {}
        page_num_values  = dph.get('num_values', remaining)
        encoding         = dph.get('encoding', _ENC_PLAIN)

        # Forward progress comes from `pos`, not `remaining` — dictionary
        # pages carry no row values. Every header is at least one byte, so
        # a non-negative body size is what guarantees the loop terminates.
        if compressed_size < 0 or page_num_values < 0:
            raise SerifValueError(
                f"Column '{col_name}': corrupt page header "
                f"(compressed size {compressed_size}, "
                f"{page_num_values} values)")

        page_body = bytes(file_data[pos:pos + compressed_size])
        pos      += compressed_size

        if page_type == _PAGE_DICTIONARY:
            # Dictionary page — we can't decode RLE_DICTIONARY data pages,
            # but we skip the dict page itself.
            continue

        if page_type == _PAGE_DATA_V2:
            # V2 pages carry their def levels outside the (possibly
            # compressed) body and their header in field 8, which this
            # parser doesn't read. Skipping them would leave `remaining`
            # undecremented and walk the reader into garbage bytes.
            raise SerifValueError(
                f"Column '{col_name}': DataPage V2 pages are not supported "
                "by this reader. Re-write the file with data page version 1 "
                "(the default in most tools)."
            )

        if page_type != _PAGE_DATA:
            continue

        if encoding != _ENC_PLAIN:
            # RLE (3) here would mean RLE-encoded *values* (legal for
            # booleans) — decoding them as PLAIN bit-packing yields
            # well-formed garbage, so it raises like the dictionary
            # encodings do.
            raise SerifValueError(
                f"Column '{col_name}': unsupported data page value encoding "
                f"{encoding}. This reader supports PLAIN (0) only; dictionary "
                "(PLAIN_DICTIONARY=2 / RLE_DICTIONARY=8) and RLE-encoded "
                "boolean (RLE=3) pages cannot be read by this module."
            )

        page_body = _decompress(page_body, codec, col_name,
                                ph['uncompressed_page_size'])

        body_pos   = 0
        null_flags = None

        if is_optional:
            null_flags, body_pos = _decode_def_levels(page_body, body_pos, page_num_values)
            if len(null_flags) != page_num_values:
                raise SerifValueError(
                    f"Column '{col_name}': malformed definition levels; "
                    f"expected {page_num_values}, decoded {len(null_flags)}")

        non_null_count = (
            sum(1 for f in null_flags if not f)
            if null_flags is not None
            else page_num_values
        )

        if kind is str:
            # String fast path: build StringStorage directly from raw bytes.
            # No .decode() calls — offsets built from length prefixes, raw
            # UTF-8 bytes copied into a single contiguous buffer.
            page_storage = _decode_str_raw(page_body, body_pos, null_flags, non_null_count)
            page_results.append(page_storage)
        elif kind is _Decimal:
            # Decimal fast path: build DecimalStorage directly from raw bytes.
            # Each value is exactly 16 bytes big-endian — no boxing, no loop.
            page_storage = _decode_decimal_raw(
                page_body, body_pos, null_flags, non_null_count,
                decimal_scale, decimal_precision)
            page_results.append(page_storage)
        elif kind is bool:
            # Bool fast path: unpack PLAIN BOOLEAN bits straight into a
            # BoolStorage bytearray — no interned-bool boxing.
            page_storage = _decode_bool_raw(page_body, body_pos,
                                            null_flags, non_null_count)
            page_results.append(page_storage)
        elif kind is _date or kind is _datetime:
            # Temporal fast path: DATE days / TIMESTAMP micros are already
            # DateStorage / DatetimeStorage ticks — no date objects built.
            page_storage = _decode_temporal_raw(
                page_body, body_pos, null_flags, non_null_count,
                kind, phys_type, conv_type, col_name)
            page_results.append(page_storage)
        elif kind is object:
            # Null logical type: the spec allows no present values. A page
            # claiming some has values we have no faithful type for.
            if non_null_count:
                raise SerifValueError(
                    f"Column '{col_name}': Null-typed column has "
                    f"{non_null_count} non-null values; a Null column "
                    "must be null in every row.")
            page_results.append([None] * page_num_values)
        else:
            page_values, _ = _decode_plain(
                page_body, body_pos, kind, phys_type, non_null_count, conv_type
            )

            if (null_flags is not None
                    and isinstance(page_values, _pyarray.array)):
                page_result = _decode_array_raw(page_values, null_flags)
            elif null_flags is not None:
                it = iter(page_values)
                page_result = [None if f else next(it) for f in null_flags]
            else:
                page_result = page_values  # packed DOUBLE/INT64 fast path

            page_results.append(page_result)
        remaining -= page_num_values

    if not page_results:
        return _empty_chunk_result(
            kind,
            phys_type,
            is_optional,
            decimal_scale,
            decimal_precision,
        )
    return _combine_decoded_parts(page_results)


# ---------------------------------------------------------------------------
# Deferred Parquet source
# ---------------------------------------------------------------------------

def _stat_signature(st):
    return (st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns, st.st_ctime_ns)


def _dtype_for(meta):
    from .._vector.dtype import Schema
    return Schema(meta['kind'], meta['is_optional'])


def _empty_column(meta):
    dtype = _dtype_for(meta)
    if meta['kind'] is _Decimal:
        storage = DecimalStorage(
            bytearray(), meta['decimal_scale'], meta['decimal_precision'], None)
        col = Vector._from_storage(storage, dtype, name=meta['name'])
    else:
        col = Vector._from_iterable_known_dtype([], dtype, name=meta['name'])
    return col


def _column_from_raw(meta, raw):
    dtype = _dtype_for(meta)
    if isinstance(raw, (
            ArrayStorage, StringStorage, DecimalStorage, BoolStorage,
            DateStorage, DatetimeStorage)):
        return Vector._from_storage(raw, dtype, name=meta['name'])
    if isinstance(raw, _pyarray.array):
        return Vector._from_storage(
            ArrayStorage(raw, None), dtype, name=meta['name'])
    if isinstance(raw, list):
        return Vector._from_iterable_known_dtype(
            raw, dtype, name=meta['name'])
    raise RuntimeError(
        f"Parquet decoder returned unsupported {type(raw).__name__} "
        f"representation for column '{meta['name']}'")


def _filter_column(col, mask):
    return col._clone(
        _filter_storage(col._storage, mask._storage),
        name=col._name,
    )


def _mask_has_true(mask, start, stop):
    """Search a BoolStorage byte range without slicing or bit-packing it."""
    storage = mask._storage
    pos = storage._data.find(b'\x01', start, stop)
    nulls = storage._mask
    while pos != -1:
        if nulls is None or not nulls.is_null(pos):
            return True
        pos = storage._data.find(b'\x01', pos + 1, stop)
    return False


def _combine_columns(columns, meta):
    if not columns:
        return _empty_column(meta)
    if len(columns) == 1:
        return columns[0]

    storages = [col._storage for col in columns]
    storage_types = (
        ArrayStorage,
        BoolStorage,
        StringStorage,
        DecimalStorage,
        DateStorage,
        DatetimeStorage,
        TupleStorage,
    )
    if not any(
            all(isinstance(storage, storage_type) for storage in storages)
            for storage_type in storage_types):
        raise RuntimeError(
            f"Parquet column '{meta['name']}' produced mixed storage types: "
            + ", ".join(type(storage).__name__ for storage in storages))
    combined = concatenate_storages(storages)
    return Vector._from_storage(combined, _dtype_for(meta), name=meta['name'])


class _ParquetSource:
    """Immutable footer snapshot plus bounded column-chunk loaders."""

    def __init__(self, path, signature, file_meta, columns, use_arrow):
        self.path = path
        self.signature = signature
        self.num_rows = file_meta.get('num_rows', 0)
        self.row_groups = file_meta.get('row_groups', [])
        self.columns = columns
        self.use_arrow = use_arrow
        row_group_rows = sum(
            group.get('num_rows', 0) for group in self.row_groups)
        if row_group_rows != self.num_rows:
            raise SerifValueError(
                f"'{path}': Parquet row-group counts total {row_group_rows}, "
                f"but the footer declares {self.num_rows} rows")

        by_name = {}
        for idx, meta in enumerate(columns):
            by_name.setdefault(meta['name'], []).append(idx)

        self.chunks = []
        for row_group in self.row_groups:
            aligned = [None] * len(columns)
            seen = {}
            for chunk in row_group.get('columns', []):
                cm = chunk.get('meta_data')
                if cm is None:
                    continue
                path_parts = cm.get('path_in_schema', [])
                name = path_parts[-1] if path_parts else None
                candidates = by_name.get(name)
                if not candidates:
                    continue
                nth = seen.get(name, 0)
                seen[name] = nth + 1
                if nth < len(candidates):
                    aligned[candidates[nth]] = cm
            self.chunks.append(aligned)

    def schema_columns(self):
        return tuple(_empty_column(meta) for meta in self.columns)

    def _open_checked(self):
        try:
            handle = open(self.path, 'rb')
        except OSError as exc:
            raise SerifValueError(
                f"Parquet source '{self.path}' is no longer readable") from exc
        if _stat_signature(_os.fstat(handle.fileno())) != self.signature:
            handle.close()
            raise SerifValueError(
                f"Parquet source '{self.path}' changed after read_parquet(); "
                "create a new table from the current file"
            )
        return handle

    def _selection(self, mask):
        groups = []
        segments = []
        cursor = 0
        for idx, row_group in enumerate(self.row_groups):
            count = row_group.get('num_rows', 0)
            if mask is None:
                segment = None
                keep = True
            else:
                stop = cursor + count
                keep = _mask_has_true(mask, cursor, stop)
                segment = None
                if keep:
                    segment = (mask if cursor == 0 and stop == len(mask)
                               else mask[cursor:stop])
            cursor += count
            if keep:
                groups.append(idx)
                segments.append(segment)
        return groups, segments

    def load_column(self, idx, mask=None):
        meta = self.columns[idx]
        groups, segments = self._selection(mask)
        if not groups:
            return _empty_column(meta)

        arrow_accel = _load_arrow_accel() if self.use_arrow else None
        if arrow_accel is not None:
            # Arrow opens the path itself, so validate the captured file
            # identity immediately before handing it over.
            with self._open_checked():
                pass
            masked = segments[0] is not None
            arrow_groups = arrow_accel.try_read_column(
                self.path, idx, groups, batched=masked)
            if arrow_groups is not DECLINED:
                if arrow_groups is None:
                    raise RuntimeError(
                        "Arrow Parquet backend returned None instead of "
                        "column batches or DECLINED")
                if not masked:
                    return _combine_columns(
                        [piece for group in arrow_groups for piece in group],
                        meta,
                    )

                pieces = []
                for arrow_pieces, segment in zip(
                        arrow_groups, segments, strict=True):
                    cursor = 0
                    for piece in arrow_pieces:
                        stop = cursor + len(piece)
                        pieces.append(_filter_column(
                            piece, segment[cursor:stop]))
                        cursor = stop
                    if cursor != len(segment):
                        raise RuntimeError(
                            "Arrow column batches did not match the selected "
                            "Parquet row group")
                return _combine_columns(pieces, meta)

        pieces = []
        with self._open_checked() as handle:
            for group_idx, segment in zip(groups, segments):
                cm = self.chunks[group_idx][idx]
                if cm is None:
                    raise SerifValueError(
                        f"'{self.path}': missing Parquet data for column "
                        f"'{meta['name']}' in row group {group_idx}")
                start = cm.get('data_page_offset', 0)
                size = cm.get('total_compressed_size', 0)
                handle.seek(start)
                chunk_bytes = handle.read(size)
                local_meta = dict(cm)
                local_meta['data_page_offset'] = 0
                try:
                    raw = _read_column_chunk(
                        memoryview(chunk_bytes),
                        local_meta,
                        kind=meta['kind'],
                        phys_type=meta['phys_type'],
                        conv_type=meta['conv_type'],
                        is_optional=meta['is_optional'],
                        col_name=meta['name'],
                        decimal_scale=meta.get('decimal_scale'),
                        decimal_precision=meta.get('decimal_precision'),
                    )
                except (IndexError, _struct.error) as exc:
                    raise SerifValueError(
                        f"'{self.path}': truncated or corrupt Parquet data "
                        f"for column '{meta['name']}'") from exc
                piece = _column_from_raw(meta, raw)
                if segment is not None:
                    piece = _filter_column(piece, segment)
                pieces.append(piece)
        return _combine_columns(pieces, meta)


from ..table import Table as _Table
from .._table.columns import adopt_columns as _adopt_table_columns
from .._table.columns import mapped_column_index as _mapped_column_index
from .._table.columns import resolve_column_key as _resolve_table_column


class _ParquetTable(_Table):
    """Footer-backed Table; individual columns materialize on access."""

    _mat = None
    _source = None
    _gathered = None
    _schema_cols = None

    def __new__(cls, source):
        return object.__new__(cls)

    def __init__(self, source):
        schema_cols = source.schema_columns()
        metadata_table = _Table._from_columns_nocopy(
            list(schema_cols),
            warn_duplicates=False,
        )
        object.__setattr__(self, '_source', source)
        object.__setattr__(self, '_schema_cols', tuple(metadata_table.cols()))
        object.__setattr__(self, '_gathered', {})
        object.__setattr__(self, '_mat', None)
        object.__setattr__(self, '_dtype', None)
        object.__setattr__(self, '_name', None)
        object.__setattr__(self, '_repr_rows', None)
        object.__setattr__(self, '_length', source.num_rows)
        object.__setattr__(self, '_column_map', metadata_table._column_map)
        object.__setattr__(self, '_warned_collisions',
                           set(metadata_table._warned_collisions))
        object.__setattr__(self, '_batch_edit', None)
        _adopt_table_columns(self, self._schema_cols)

    def _gather_column(self, idx):
        col = self._gathered.get(idx)
        if col is None:
            col = self._source.load_column(idx)
            _adopt_table_columns(self, (col,))
            self._gathered[idx] = col
        return col

    @property
    def _storage(self):
        mat = self._mat
        if mat is None:
            cols = tuple(self._gather_column(i)
                         for i in range(len(self._schema_cols)))
            mat = TupleStorage.from_iterable(cols, nullable=False)
            object.__setattr__(self, '_mat', mat)
            self._release_source()
        return mat

    @_storage.setter
    def _storage(self, value):
        object.__setattr__(self, '_mat', value)
        if self._source is not None:
            self._release_source()

    def _release_source(self):
        object.__setattr__(self, '_source', None)
        object.__setattr__(self, '_schema_cols', None)
        object.__setattr__(self, '_gathered', None)

    def _mask_capture(self):
        if self._mat is not None:
            return tuple(col.copy() for col in self._storage), None
        captured = tuple(col.copy() for col in self._schema_cols)
        cached = {idx: col.copy() for idx, col in self._gathered.items()}
        source = self._source

        def load(idx, mask):
            col = cached.get(idx)
            if col is not None:
                return _filter_column(col, mask)
            return source.load_column(idx, mask)

        return captured, load

    def __getattr__(self, attr):
        if self._mat is None:
            idx = _mapped_column_index(self._column_map, attr, self._schema_cols)
            if idx is not None:
                return self._gather_column(idx)
        return _Table.__getattr__(self, attr)

    def __getitem__(self, key):
        if self._mat is None:
            if isinstance(key, str):
                return self._gather_column(
                    _resolve_table_column(self._schema_cols, key, self._column_map))
            if isinstance(key, tuple) and key and all(isinstance(k, str) for k in key):
                return _Table([self[name] for name in key])
        return _Table.__getitem__(self, key)

    def cols(self, key=None):
        reject_boolean_position(key)
        if self._mat is None and isinstance(key, int):
            idx = key if key >= 0 else key + len(self._schema_cols)
            if not 0 <= idx < len(self._schema_cols):
                raise SerifIndexError(
                    f"Column index {key} out of range (table has "
                    f"{len(self._schema_cols)} columns)")
            return self._gather_column(idx)
        return _Table.cols(self, key)

    def __len__(self):
        if self._mat is None:
            return self._length
        return _Table.__len__(self)

    @property
    def shape(self):
        if self._mat is None:
            count = len(self._schema_cols)
            return (self._length if count else 0, count)
        return _Table.shape.fget(self)

    def column_names(self):
        if self._mat is None:
            return [col._name for col in self._schema_cols]
        return _Table.column_names(self)

    def _schema_columns(self):
        if self._mat is None:
            return self._schema_cols
        return _Table._schema_columns(self)


# ---------------------------------------------------------------------------
# read_parquet
# ---------------------------------------------------------------------------

def _read_parquet_eager(path: str):
    """
    Read a Parquet file into a Table.

    Supports PLAIN encoding, UNCOMPRESSED and GZIP compression.
    Does not support: Snappy, LZ4, Zstd; dictionary encoding; nested schemas.
    Multiple row groups are concatenated in order.

    Parameters
    ----------
    path : str

    Returns
    -------
    Table
    """
    from ..table import Table

    arrow_accel = _load_arrow_accel()
    if arrow_accel is not None:
        result = arrow_accel.try_read(path)
        if result is not DECLINED:
            if not isinstance(result, Table):
                raise RuntimeError(
                    "Arrow Parquet backend returned a non-Table result")
            return result
        # Declined (unsupported column type, parse error, …): fall through
        # to the pure reader, whose errors are the ones users should see.

    with open(path, 'rb') as f:
        raw = f.read()

    data = memoryview(raw)
    n    = len(data)

    if n < 12:
        raise SerifValueError(f"'{path}' is too small to be a valid Parquet file")

    if bytes(data[:4]) != _MAGIC or bytes(data[n - 4:n]) != _MAGIC:
        raise SerifValueError(f"'{path}' is not a valid Parquet file (bad magic bytes)")

    footer_len   = _struct.unpack_from('<I', data, n - 8)[0]
    footer_start = n - 8 - footer_len

    if footer_start < 4 or footer_len <= 0:
        raise SerifValueError(
            f"'{path}': invalid Parquet footer length {footer_len}"
        )

    footer_bytes = bytes(data[footer_start:footer_start + footer_len])
    try:
        file_meta, _ = _parse_file_metadata(footer_bytes, 0)
    except (IndexError, _struct.error) as e:
        raise SerifValueError(
            f"'{path}': truncated or corrupt Parquet footer") from e

    schema_elems = file_meta.get('schema', [])
    row_groups   = file_meta.get('row_groups', [])

    if not schema_elems:
        raise SerifValueError(f"'{path}': empty or missing Parquet schema")

    # schema_elems[0] = root group element; [1:] = leaf columns
    leaf_schemas = [s for s in schema_elems[1:] if s.get('type') is not None]

    if not leaf_schemas:
        require_table_shape(file_meta.get('num_rows', 0), 0)
        return Table(())

    # Resolve Python type for each leaf schema element
    col_meta = []
    for s in leaf_schemas:
        kind, phys_type, conv_type = _elem_to_kind(s)
        col_meta.append({
            'name':              s['name'],
            'kind':              kind,
            'phys_type':         phys_type,
            'conv_type':         conv_type,
            'is_optional':       s.get('repetition_type') == _REP_OPTIONAL,
            'decimal_scale':     s.get('scale'),
            'decimal_precision': s.get('precision'),
        })

    # Accumulate chunks per schema-leaf POSITION (not name): duplicate
    # column names are legal in both Parquet and serif (invariant #6), and
    # a name-keyed accumulator would silently merge them.
    col_chunks = [[] for _ in col_meta]
    name_to_indices = {}
    for i, m in enumerate(col_meta):
        name_to_indices.setdefault(m['name'], []).append(i)

    for rg in row_groups:
        # Within a row group, the nth chunk bearing a name maps to the nth
        # schema leaf with that name, in order.
        seen_count = {}
        for cc in rg.get('columns', []):
            cm = cc.get('meta_data')
            if cm is None:
                continue

            path_parts = cm.get('path_in_schema', [])
            col_name   = path_parts[-1] if path_parts else None
            candidates = name_to_indices.get(col_name)
            if not candidates:
                continue
            nth = seen_count.get(col_name, 0)
            seen_count[col_name] = nth + 1
            if nth >= len(candidates):
                continue
            col_idx = candidates[nth]
            meta_entry = col_meta[col_idx]


            try:
                chunk_values = _read_column_chunk(
                    data,
                    cm,
                    kind              = meta_entry['kind'],
                    phys_type         = meta_entry['phys_type'],
                    conv_type         = meta_entry['conv_type'],
                    is_optional       = meta_entry['is_optional'],
                    col_name          = col_name,
                    decimal_scale     = meta_entry.get('decimal_scale'),
                    decimal_precision = meta_entry.get('decimal_precision'),
                )
            except (IndexError, _struct.error) as e:
                raise SerifValueError(
                    f"'{path}': truncated or corrupt Parquet data for "
                    f"column '{col_name}'") from e
            col_chunks[col_idx].append(chunk_values)

    result_cols = []
    for col_idx, m in enumerate(col_meta):
        if col_chunks[col_idx]:
            raw = _combine_decoded_parts(col_chunks[col_idx])
            col = _column_from_raw(m, raw)
        else:
            col = _empty_column(m)

        result_cols.append(col)

    return Table._from_columns_nocopy(result_cols)


def read_parquet(path: str):
    """Read a Parquet file as a footer-backed Table.

    Schema, names, shape, and row-group metadata are read immediately.
    Column values materialize individually when accessed; a subsequent
    boolean mask is carried into the remaining Parquet column reads.
    """
    path = _os.path.abspath(_os.fspath(path))
    try:
        with open(path, 'rb') as handle:
            signature = _stat_signature(_os.fstat(handle.fileno()))
            n = signature[2]
            if n < 12:
                raise SerifValueError(
                    f"'{path}' is too small to be a valid Parquet file")
            handle.seek(0)
            head = handle.read(4)
            handle.seek(n - 8)
            trailer = handle.read(8)
            if head != _MAGIC or trailer[4:] != _MAGIC:
                raise SerifValueError(
                    f"'{path}' is not a valid Parquet file (bad magic bytes)")
            footer_len = _struct.unpack_from('<I', trailer, 0)[0]
            footer_start = n - 8 - footer_len
            if footer_start < 4 or footer_len <= 0:
                raise SerifValueError(
                    f"'{path}': invalid Parquet footer length {footer_len}")
            handle.seek(footer_start)
            footer_bytes = handle.read(footer_len)
    except OSError as exc:
        raise SerifValueError(f"Cannot read Parquet file '{path}'") from exc

    try:
        file_meta, _ = _parse_file_metadata(footer_bytes, 0)
    except (IndexError, _struct.error) as exc:
        raise SerifValueError(
            f"'{path}': truncated or corrupt Parquet footer") from exc

    schema_elems = file_meta.get('schema', [])
    if not schema_elems:
        raise SerifValueError(f"'{path}': empty or missing Parquet schema")

    leaf_schemas = [
        schema for schema in schema_elems[1:]
        if schema.get('type') is not None
    ]
    if not leaf_schemas:
        require_table_shape(file_meta.get('num_rows', 0), 0)
        return _Table(())

    columns = []
    for schema in leaf_schemas:
        kind, phys_type, conv_type = _elem_to_kind(schema)
        columns.append({
            'name': schema['name'],
            'kind': kind,
            'phys_type': phys_type,
            'conv_type': conv_type,
            'is_optional': schema.get('repetition_type') == _REP_OPTIONAL,
            'decimal_scale': schema.get('scale'),
            'decimal_precision': schema.get('precision'),
        })

    source = _ParquetSource(
        path,
        signature,
        file_meta,
        columns,
        use_arrow=_USE_ARROW,
    )
    return _ParquetTable(source)
