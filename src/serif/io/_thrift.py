"""Thrift compact protocol primitives for Parquet metadata."""

from __future__ import annotations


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


def _field_header(data, pos, previous):
    """Return field id, compact type and payload offset. STOP has no id."""
    header = data[pos]
    pos += 1
    if header == 0:
        return None, 0, pos
    delta = header >> 4
    if delta:
        return previous + delta, header & 15, pos
    # A long-form id follows the header as a zigzag varint.
    field_id, pos = _dec_i32(data, pos)
    return field_id, header & 15, pos


def _skip_struct(data, pos: int) -> int:
    fid = 0
    while True:
        fid, tc, pos = _field_header(data, pos, fid)
        if fid is None:
            return pos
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
