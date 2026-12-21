"""Storage-backed PLAIN encoding and atomic Parquet file writes."""

from __future__ import annotations

import array as _pyarray
import os as _os
import struct as _struct
import tempfile as _tempfile
from datetime import date as _date, datetime as _datetime
from decimal import Decimal as _Decimal

from ..errors import SerifTypeError, SerifValueError
from .._vector.nullable import BitMask
from .._vector.categorical import _Category
from .._vector.storage import (
    ArrayStorage, BoolStorage, DateStorage, DatetimeStorage, DecimalStorage, StringStorage,
    TupleStorage, decimal_coefficient,
)
from ..table import Table as _Table
from ._thrift import _varint_encode
from ._parquet_format import (
    _MAGIC, _T_BOOLEAN, _T_INT32, _T_INT64, _T_DOUBLE, _T_BYTE_ARRAY,
    _T_FIXED_LEN_BYTE_ARRAY, _REP_REQUIRED, _REP_OPTIONAL, _CT_UTF8, _CT_DATE, _CT_DECIMAL,
    _CT_TIMESTAMP_MICROS, _CODEC_UNCOMPRESSED, _enc_schema_element,
    _enc_null_schema_element, _enc_decimal_schema_element, _enc_data_page_header,
    _enc_page_header, _enc_column_metadata, _enc_column_chunk, _enc_row_group,
    _enc_file_metadata,
)


# ---------------------------------------------------------------------------
# Definition level encoding
# ---------------------------------------------------------------------------

def _finish_def_levels(packed: bytearray, nrows: int) -> bytes:
    """Wrap packed definition-level bits in Parquet's bit-packed run."""
    if nrows == 0:
        return _struct.pack('<I', 0)

    num_groups = (nrows + 7) // 8
    run_hdr = _varint_encode((num_groups << 1) | 1)
    encoded = run_hdr + bytes(packed)
    return _struct.pack('<I', len(encoded)) + encoded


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
    if not isinstance(table, _Table):
        raise SerifTypeError("write_parquet expects a Table")

    path = _os.path.abspath(_os.fspath(path))
    nrows = len(table)
    ncols = len(table._storage)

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
    chunks = []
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
            f.write(full_page)
            del value_bytes, page_body, full_page

            meta = _enc_column_metadata(
                phys_type=info['phys_type'],
                conv_type=info['conv_type'],
                col_name=info['name'],
                codec=_CODEC_UNCOMPRESSED,
                num_values=n,
                total_uncompressed=total_size,
                total_compressed=total_size,
                data_page_offset=file_offset,
                nullable=nullable,
            )
            chunks.append(_enc_column_chunk(meta, file_offset))
            file_offset += total_size

        # A table without columns has a schema but no row groups.
        groups = [_enc_row_group(chunks, file_offset - len(_MAGIC), nrows)] if chunks else []
        footer = _enc_file_metadata(schema_elems, groups, nrows)
        f.write(footer)
        f.write(_struct.pack('<I', len(footer)))
        f.write(_MAGIC)
