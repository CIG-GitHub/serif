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
           faithful Python value (TIME, unsigned 32/64-bit ints,
           nanosecond timestamps) — never silent wrong values.

Supported column types (write & read):
    bool      → BOOLEAN  (bit-packed)
    int       → INT64    (ArrayStorage 'q' only; TupleStorage raises — ints
                          may be arbitrarily wide, which doesn't fit INT64)
    float     → DOUBLE
    str       → BYTE_ARRAY + ConvertedType=UTF8
    date      → INT32    + ConvertedType=DATE (days since 1970-01-01)
    datetime  → INT64    + TIMESTAMP(MICROS, isAdjustedToUTC=false) (µs since epoch)

    Decimal   → FIXED_LEN_BYTE_ARRAY with precision and scale
    all-None  → INT32    + LogicalType=Null (every row null, no value bytes);
                           reads back as an all-None object column

object (mixed-type) columns and unsupported physical types raise SerifTypeError.
External files with dictionary encoding or nested schemas are not supported.
"""

from __future__ import annotations

import array as _pyarray
import os as _os
import struct as _struct
from decimal import Decimal as _Decimal

from .._execution import DECLINED
from .._validation import require_table_shape
from ..errors import SerifValueError
from ..vector import Vector
from .._vector.selection import filter_storage as _filter_storage
from .._vector.storage import (
    ArrayStorage, BoolStorage, DateStorage, DatetimeStorage, DecimalStorage, StringStorage,
    TupleStorage, concatenate_storages,
)
from ..table import Table as _Table
from .._table.deferred import DeferredTable as _ParquetTable
from ._parquet_format import _MAGIC, _REP_OPTIONAL, _parse_file_metadata, _elem_to_kind
from ._parquet_decode import _combine_decoded_parts, _read_column_chunk
from ._parquet_write import write_parquet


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

    def _chunk(self, group_idx, idx):
        cm = self.chunks[group_idx][idx]
        if cm is None:
            raise SerifValueError(
                f"'{self.path}': missing Parquet data for column "
                f"'{self.columns[idx]['name']}' in row group {group_idx}")
        return cm

    def _decode(self, data, cm, meta):
        try:
            return _read_column_chunk(
                data, cm, kind=meta['kind'], phys_type=meta['phys_type'],
                conv_type=meta['conv_type'], is_optional=meta['is_optional'],
                col_name=meta['name'], decimal_scale=meta['decimal_scale'],
                decimal_precision=meta['decimal_precision'],
            )
        except (IndexError, _struct.error) as exc:
            raise SerifValueError(
                f"'{self.path}': truncated or corrupt Parquet data "
                f"for column '{meta['name']}'") from exc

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
                cm = self._chunk(group_idx, idx)
                handle.seek(cm.get('data_page_offset', 0))
                data = handle.read(cm.get('total_compressed_size', 0))
                raw = self._decode(memoryview(data), dict(cm, data_page_offset=0), meta)
                piece = _column_from_raw(meta, raw)
                if segment is not None:
                    piece = _filter_column(piece, segment)
                pieces.append(piece)
        return _combine_columns(pieces, meta)


def _read_source(path, *, use_arrow):
    """Validate the footer and align chunks by schema position, including duplicate names."""
    path = _os.path.abspath(_os.fspath(path))
    try:
        with open(path, 'rb') as handle:
            signature = _stat_signature(_os.fstat(handle.fileno()))
            n = signature[2]
            if n < 12:
                raise SerifValueError(
                    f"'{path}' is too small to be a valid Parquet file")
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
        raise SerifValueError(
            "read_parquet() expected a readable Parquet file.\n"
            f"Received {type(exc).__name__} while reading '{path}'.\n"
            "Check the file path and read permissions."
        ) from exc

    try:
        file_meta, _ = _parse_file_metadata(footer_bytes, 0)
    except (IndexError, _struct.error) as exc:
        raise SerifValueError(
            f"'{path}': truncated or corrupt Parquet footer") from exc

    schema_elems = file_meta.get('schema', [])
    if not schema_elems:
        raise SerifValueError(f"'{path}': empty or missing Parquet schema")

    columns = []
    for schema in schema_elems[1:]:
        if schema.get('type') is None:
            continue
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

    if not columns:
        require_table_shape(file_meta.get('num_rows', 0), 0)
    return _ParquetSource(path, signature, file_meta, columns, use_arrow=use_arrow)


def _read_parquet_eager(path: str):
    """Whole-file reference path for parity checks with Arrow and bounded reads."""
    arrow = _load_arrow_accel()
    if arrow is not None:
        result = arrow.try_read(path)
        if result is not DECLINED:
            if not isinstance(result, _Table):
                raise RuntimeError("Arrow Parquet backend returned a non-Table result")
            return result

    source = _read_source(path, use_arrow=False)
    with source._open_checked() as handle:
        data = memoryview(handle.read())
    columns = []
    for idx, meta in enumerate(source.columns):
        parts = [source._decode(data, source._chunk(group, idx), meta)
                 for group in range(len(source.row_groups))]
        columns.append(_column_from_raw(meta, _combine_decoded_parts(parts))
                       if parts else _empty_column(meta))
    return _Table._from_columns_nocopy(columns)


def read_parquet(path: str):
    """Read a Parquet file as a footer-backed Table.

    Schema, names, shape, and row-group metadata are read immediately.
    Column values materialize individually when accessed; a subsequent
    boolean mask is carried into the remaining Parquet column reads.
    """
    source = _read_source(path, use_arrow=_USE_ARROW)
    return _ParquetTable(source) if source.columns else _Table(())
