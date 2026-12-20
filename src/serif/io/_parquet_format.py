"""Parquet enums, metadata encoding, footer and page header parsing, and logical types."""

from __future__ import annotations

from datetime import date as _date, datetime as _datetime
from decimal import Decimal as _Decimal

from ..errors import SerifTypeError
from ._thrift import (
    _TC_BOOL_TRUE, _TC_BOOL_FALSE, _TC_I32, _TC_I64, _TC_BINARY, _TC_LIST, _TC_STRUCT,
    _ThriftWriter, _field_header, _dec_i32, _dec_i64, _dec_str, _skip_field, _list_header,
)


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


# -- LogicalType (SchemaElement field 10) --

def _parse_timestamp_unit(data, pos: int):
    """
    TimestampType{1: bool isAdjustedToUTC, 2: TimeUnit unit}. TimeUnit is a
    union of EMPTY structs, so the inner field id IS the unit
    (1=MILLIS, 2=MICROS, 3=NANOS).
    """
    unit = adjusted = None
    fid = 0
    while True:
        fid, tc, pos = _field_header(data, pos, fid)
        if fid is None:
            break
        if fid == 1 and tc in (_TC_BOOL_TRUE, _TC_BOOL_FALSE):
            adjusted = tc == _TC_BOOL_TRUE
        elif fid == 2 and tc == _TC_STRUCT:
            inner_id = 0
            while True:
                inner_id, inner_type, pos = _field_header(data, pos, inner_id)
                if inner_id is None:
                    break
                unit = inner_id
                pos = _skip_field(data, pos, inner_type)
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
    fid = 0
    while True:
        fid, tc, pos = _field_header(data, pos, fid)
        if fid is None:
            break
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
    fid = 0
    while True:
        fid, tc, pos = _field_header(data, pos, fid)
        if fid is None:
            break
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
    fid = 0
    while True:
        fid, tc, pos = _field_header(data, pos, fid)
        if fid is None:
            break
        if   fid == 1  and tc == _TC_I32:  r['type'],                    pos = _dec_i32(data, pos)
        elif fid == 2  and tc == _TC_LIST:  r['encodings'],               pos = _parse_list(data, pos, _dec_i32)
        elif fid == 3  and tc == _TC_LIST:  r['path_in_schema'],          pos = _parse_list(data, pos, _dec_str)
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
    fid = 0
    while True:
        fid, tc, pos = _field_header(data, pos, fid)
        if fid is None:
            break
        if   fid == 2 and tc == _TC_I64:    r['file_offset'], pos = _dec_i64(data, pos)
        elif fid == 3 and tc == _TC_STRUCT:  r['meta_data'],   pos = _parse_column_metadata(data, pos)
        else: pos = _skip_field(data, pos, tc)
    return r, pos


# -- RowGroup --

def _parse_row_group(data, pos: int):
    r = {'columns': [], 'total_byte_size': 0, 'num_rows': 0}
    fid = 0
    while True:
        fid, tc, pos = _field_header(data, pos, fid)
        if fid is None:
            break
        if   fid == 1 and tc == _TC_LIST:
            r['columns'], pos = _parse_list(data, pos, _parse_column_chunk)
        elif fid == 2 and tc == _TC_I64: r['total_byte_size'], pos = _dec_i64(data, pos)
        elif fid == 3 and tc == _TC_I64: r['num_rows'],        pos = _dec_i64(data, pos)
        else: pos = _skip_field(data, pos, tc)
    return r, pos


# -- FileMetaData --

def _parse_file_metadata(data, pos: int):
    r = {'version': None, 'schema': [], 'num_rows': 0, 'row_groups': []}
    fid = 0
    while True:
        fid, tc, pos = _field_header(data, pos, fid)
        if fid is None:
            break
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
    fid = 0
    while True:
        fid, tc, pos = _field_header(data, pos, fid)
        if fid is None:
            break
        if   fid == 1 and tc == _TC_I32: r['num_values'],                   pos = _dec_i32(data, pos)
        elif fid == 2 and tc == _TC_I32: r['encoding'],                      pos = _dec_i32(data, pos)
        elif fid == 3 and tc == _TC_I32: r['definition_level_encoding'],     pos = _dec_i32(data, pos)
        elif fid == 4 and tc == _TC_I32: r['repetition_level_encoding'],     pos = _dec_i32(data, pos)
        else: pos = _skip_field(data, pos, tc)
    return r, pos


def _parse_page_header(data, pos: int):
    r = {'type': None, 'uncompressed_page_size': 0,
         'compressed_page_size': 0, 'data_page_header': None}
    fid = 0
    while True:
        fid, tc, pos = _field_header(data, pos, fid)
        if fid is None:
            break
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
