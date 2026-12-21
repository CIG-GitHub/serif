"""Parquet page decompression, definition levels and PLAIN column decoding."""

from __future__ import annotations

import array as _pyarray
import struct as _struct
from datetime import date as _date, datetime as _datetime
from decimal import Decimal as _Decimal
from itertools import repeat

from ..errors import SerifTypeError, SerifValueError
from .._vector.nullable import BitMask, _BitMaskBuilder
from .._vector.storage import (
    ArrayStorage, BoolStorage, DateStorage, DatetimeStorage, DecimalStorage, StringStorage,
    concatenate_storages,
)
from ._thrift import _varint_decode
from ._parquet_format import (
    _T_INT32, _T_INT64, _T_FLOAT, _T_DOUBLE, _CT_TIMESTAMP_MILLIS, _ENC_PLAIN,
    _CODEC_UNCOMPRESSED, _CODEC_GZIP, _CODEC_SNAPPY, _PAGE_DATA, _PAGE_DICTIONARY,
    _PAGE_DATA_V2, _parse_page_header,
)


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


def _decode_numbers(data, pos, phys_type, count):
    """Widen 32-bit numbers in Python, retaining native packed 64-bit buffers."""
    if phys_type in (_T_INT32, _T_FLOAT):
        code = 'i' if phys_type == _T_INT32 else 'f'
        return list(_struct.unpack_from(f'<{count}{code}', data, pos))
    if phys_type not in (_T_INT64, _T_DOUBLE):
        raise SerifTypeError(f"Unsupported numeric Parquet physical type {phys_type}")
    values = _pyarray.array('q' if phys_type == _T_INT64 else 'd')
    values.frombytes(data[pos:pos + count * 8])
    return values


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
    # A null repeats the previous offset without consuming any page bytes.
    parts = []
    offsets = [0]
    pos = body_pos
    flags = repeat(False, non_null_count) if null_flags is None else null_flags
    for is_null in flags:
        length = 0
        if not is_null:
            length = _struct.unpack_from('<I', page_body, pos)[0]
            pos += 4
            parts.append(page_body[pos:pos + length])
            pos += length
        offsets.append(offsets[-1] + length)
    return StringStorage.from_raw(
        b''.join(parts), _pyarray.array('I', offsets), _page_mask(null_flags, non_null_count))


def _page_mask(null_flags, non_null_count):
    """Optional pages with no nulls need no validity bitmap."""
    if null_flags is None or len(null_flags) == non_null_count:
        return None
    return BitMask.from_iterable(null_flags)


def _decode_decimal_raw(page_body: bytes, body_pos: int,
                         null_flags, non_null_count: int,
                         scale: int, precision: int) -> DecimalStorage:
    """
    Build a DecimalStorage from PLAIN FIXED_LEN_BYTE_ARRAY page data.

    Each non-null value is exactly 16 bytes, big-endian two's complement —
    Parquet DECIMAL native format matches DecimalStorage._buf directly.
    """

    non_null_bytes = bytes(page_body[body_pos:body_pos + non_null_count * 16])

    mask = _page_mask(null_flags, non_null_count)
    if mask is None:
        return DecimalStorage.from_raw_be(non_null_bytes, scale, precision, None)

    buf = bytearray()
    pos = 0
    for is_null in null_flags:
        if is_null:
            buf.extend(b'\x00' * 16)
        else:
            buf.extend(non_null_bytes[pos:pos + 16])
            pos += 16
    return DecimalStorage(buf, scale, precision, mask)


def _decode_bool_raw(page_body: bytes, body_pos: int,
                     null_flags, non_null_count: int) -> BoolStorage:
    """
    Build a BoolStorage directly from PLAIN BOOLEAN page data.

    PLAIN BOOLEAN is bit-packed LSB-first — one unpack pass writes 0/1
    bytes straight into the storage buffer, no interned-bool boxing.
    """

    bits = page_body[body_pos:body_pos + (non_null_count + 7) // 8]
    # The value count is a header claim; the packed bits are what the page
    # holds. Check before allocating so a tiny page can't demand gigabytes.
    if len(bits) * 8 < non_null_count:
        raise IndexError(
            f"BOOLEAN page claims {non_null_count} values; "
            f"{len(bits)} bytes of bits remain")

    # Null positions consume no input bits and retain the zero sentinel.
    flags = repeat(False, non_null_count) if null_flags is None else null_flags
    data = bytearray(non_null_count if null_flags is None else len(null_flags))
    raw_idx = 0
    for pos, is_null in enumerate(flags):
        if not is_null:
            data[pos] = (bits[raw_idx >> 3] >> (raw_idx & 7)) & 1
            raw_idx += 1
    return BoolStorage(data, _page_mask(null_flags, non_null_count))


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

        non_null_count = null_flags.count(False) if is_optional else page_num_values

        if kind is str:
            # String fast path: build StringStorage directly from raw bytes.
            # No .decode() calls — offsets built from length prefixes, raw
            # UTF-8 bytes copied into a single contiguous buffer.
            page_result = _decode_str_raw(page_body, body_pos, null_flags, non_null_count)
        elif kind is _Decimal:
            # Decimal fast path: build DecimalStorage directly from raw bytes.
            # Each value is exactly 16 bytes big-endian — no boxing, no loop.
            page_result = _decode_decimal_raw(
                page_body, body_pos, null_flags, non_null_count,
                decimal_scale, decimal_precision)
        elif kind is bool:
            # Bool fast path: unpack PLAIN BOOLEAN bits straight into a
            # BoolStorage bytearray — no interned-bool boxing.
            page_result = _decode_bool_raw(page_body, body_pos,
                                            null_flags, non_null_count)
        elif kind is _date or kind is _datetime:
            # Temporal fast path: DATE days / TIMESTAMP micros are already
            # DateStorage / DatetimeStorage ticks — no date objects built.
            page_result = _decode_temporal_raw(
                page_body, body_pos, null_flags, non_null_count,
                kind, phys_type, conv_type, col_name)
        elif kind is object:
            # Null logical type: the spec allows no present values. A page
            # claiming some has values we have no faithful type for.
            if non_null_count:
                raise SerifValueError(
                    f"Column '{col_name}': Null-typed column has "
                    f"{non_null_count} non-null values; a Null column "
                    "must be null in every row.")
            page_result = [None] * page_num_values
        else:
            page_values = _decode_numbers(page_body, body_pos, phys_type, non_null_count)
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
