"""Optional packing of unambiguous integer fields and complete integer files."""

import csv
from array import array

from .._execution import DECLINED, _load_rust
from .._vector.storage import ArrayStorage

_rs = _load_rust()
_BLOCK_SIZE = 1 << 20


def integer_column(cells):
    """Preserve the raw list for Python if any field needs full inference."""
    kernel = getattr(_rs, 'pack_csv_int64', None)
    if kernel is None:
        return DECLINED
    output = array('q', [0]) * len(cells)
    if kernel(cells, output):
        return ArrayStorage(output)
    return DECLINED


def integer_file(stream):
    """Speculate on a private, rewindable text file with a CSV header."""
    kernel = getattr(_rs, 'csv_integer_block', None)
    # A signed int64 occupies at most 20 characters. Respect smaller limits.
    if kernel is None or csv.field_size_limit() < 20 or not stream.seekable():
        return DECLINED
    try:
        result = _read_blocks(stream, kernel)
    except (csv.Error, UnicodeDecodeError):
        # Replay through the general reader for error order and line numbers.
        result = DECLINED
    if result is DECLINED:
        stream.seek(0)
    return result


def _read_blocks(stream, kernel):
    header = next(csv.reader(stream, strict=True), None)
    if not header:
        return DECLINED

    columns = None
    while block := stream.read(_BLOCK_SIZE):
        # Finish the physical line, bounding lookahead even on malformed files.
        # Quotes and lone CRs in the body cause a full retry.
        if not block.endswith('\n'):
            tail = stream.readline(_BLOCK_SIZE)
            if len(tail) == _BLOCK_SIZE:
                return DECLINED
            block += tail
        packed = kernel(block, len(header))
        if packed is None:
            return DECLINED
        if columns is None:
            columns = [array('q') for _ in header]
        for column, data in zip(columns, packed, strict=True):
            column.frombytes(data)

    if columns is None:
        return DECLINED
    return header, [ArrayStorage(column) for column in columns]
