"""CSV reading utilities for Vector/Table."""

import csv
import math
import os
import re
from typing import TextIO

from .._execution import DECLINED
from .._validation import require_bool, require_table_shape
from .._vector.dtype import Schema, exact_numeric_promotion, promote_kinds
from .._vector.storage import storage_from_known_iterable
from ..errors import SerifValueError
from . import _csv_rust


def read_csv(file, *, delimiter=',', has_header=True, encoding='utf-8-sig', infer=True):
    """
    Read a CSV file and return a Table.

    Parameters
    ----------
    file : str, path-like or text stream
        Path to CSV file or file-like object
    delimiter : str, default ','
        Field delimiter
    has_header : bool, default True
        Whether first row contains column names
    encoding : str, default 'utf-8-sig'
        File encoding (used only if file is a path). The default reads
        plain UTF-8 unchanged and additionally strips a leading BOM so it
        can never become part of the first column name.

    infer : bool, default True
        Trim data fields, treat empty or whitespace-only fields as null,
        and infer numbers. False preserves decoded fields as strings,
        including empty fields and whitespace. In either mode, missing
        trailing fields are padded with None. A blank record has no fields.

    Raises
    ------
    SerifValueError
        If strict CSV parsing fails, a row has too many fields, or a
        numeric conversion overflows, underflows to zero or would round
        an integer during promotion to float.

    Returns
    -------
    Table
        Table with columns from the CSV file

    Examples
    --------
    >>> t = read_csv("data.csv")
    >>> t = read_csv("data.tsv", delimiter='\\t')
    >>> with open("data.csv") as f:
    ...     t = read_csv(f)
    """
    require_bool(
        has_header, "has_header", "read_csv()",
        "Use True for a header row or False for data in the first row.",
    )
    require_bool(
        infer, "infer", "read_csv()",
        "Use True to infer types or False to keep fields as text.",
    )
    if isinstance(file, (str, os.PathLike)):
        with open(file, 'r', encoding=encoding, newline='') as f:
            if (
                infer and has_header and type(delimiter) is str
                and delimiter == ',' and f.encoding in ('utf-8', 'utf-8-sig')
            ):
                result = _csv_rust.integer_file(f)
                if result is not DECLINED:
                    from ..table import Table
                    from ..vector import Vector

                    header, storages = result
                    return Table._from_columns_nocopy([
                        Vector._from_storage(storage, Schema(int, False), name=name)
                        for name, storage in zip(header, storages, strict=True)
                    ])
            return _read_csv_from_file(f, delimiter, has_header, infer)
    return _read_csv_from_file(file, delimiter, has_header, infer)


def _extend_columns(columns, rows):
    """Transpose a bounded block of validated, padded rows in C."""
    for column, cells in zip(columns, zip(*rows), strict=True):
        column.extend(cells)
    rows.clear()


def _lines(start, end):
    return f"line {start}" if start == end else f"lines {start}-{end}"


def _read_csv_from_file(file_obj: TextIO, delimiter: str, has_header: bool, infer: bool):
    """Read CSV data from an open file object."""
    from ..table import Table
    from ..vector import Vector

    reader = csv.reader(file_obj, delimiter=delimiter, strict=True)
    record = end = 0
    rows = []
    try:
        first = next(reader, None)
        if first is None:
            return Table()
        record, end = 1, reader.line_num
        width = len(first)
        if has_header:
            header = first
        else:
            require_table_shape(1, width)
            header = [f"col_{i}" for i in range(width)]
            rows.append(first)

        raw_columns = [[] for _ in header]
        for row in reader:
            record += 1
            if not width:
                require_table_shape(1, width)
            if len(row) > width:
                raise SerifValueError(
                    f"Row {record} has {len(row)} fields, but the header has "
                    f"{width} columns. CSV {_lines(end + 1, reader.line_num)}."
                )
            end = reader.line_num
            if len(row) < width:
                row.extend([None] * (width - len(row)))
            rows.append(row)
            if len(rows) == 1024:
                _extend_columns(raw_columns, rows)
    except csv.Error as exc:
        lines = _lines(end + 1, reader.line_num)
        raise SerifValueError(f"CSV record {record + 1}, {lines}: {exc}") from exc

    if rows:
        _extend_columns(raw_columns, rows)
    if has_header and record == 1 and infer:
        return Table._from_columns_nocopy([Vector(name=name) for name in header])

    columns = []
    for index, name in enumerate(header):
        cells = raw_columns[index]
        if infer:
            storage, dtype = _infer_column(cells, 2 if has_header else 1, index + 1, name)
        else:
            dtype = Schema(str, None in cells)
            storage = storage_from_known_iterable(cells, str)
        raw_columns[index] = None
        del cells
        columns.append(Vector._from_storage(storage, dtype, name=name))
    return Table._from_columns_nocopy(columns)


# A cell is numeric only if it LOOKS like a number: optional sign, ASCII
# digits, optional decimal point, optional exponent. Deliberately narrower
# than what int()/float() accept — Python-literal quirks that a CSV cell
# almost never means (underscores in "1_000", words like "nan"/"inf",
# non-ASCII digits) must stay strings.
_NUMERIC_RE = re.compile(r'^[+-]?(\d+(\.\d*)?|\.\d+)([eE][+-]?\d+)?$', re.ASCII)
_IDENTIFIER = object()


def _cell_kind(text):
    """Classify one nonempty, trimmed field without converting it."""
    digits = text[1:] if text[0] in '+-' else text
    if digits.isascii() and digits.isdecimal():
        return _IDENTIFIER if len(digits) > 1 and digits[0] == '0' else int
    return float if _NUMERIC_RE.fullmatch(text) else str


def _infer_column(cells, first_record, column, name):
    packed = _csv_rust.integer_column(cells)
    if packed is not DECLINED:
        return packed, Schema(int, False)

    # Keep the original spelling until the last possible identifier. Save
    # classifications so conversion never needs to parse the grammar again.
    kinds = []
    kind = None
    nullable = False
    for i, raw in enumerate(cells):
        text = raw.strip() if raw else None
        cells[i] = text or None
        if not text:
            nullable = True
            kinds.append(None)
            continue
        if kind is _IDENTIFIER:
            continue
        mode = _cell_kind(text)
        kinds.append(mode)
        if mode is _IDENTIFIER or kind is None:
            kind = mode
        elif mode is not kind and kind is not object:
            kind = promote_kinds(kind, mode) or object

    if kind is _IDENTIFIER or kind is str:
        return storage_from_known_iterable(cells, str), Schema(str, nullable)
    kind = kind or object
    values = _convert(cells, kinds, kind, first_record, column, name)
    return storage_from_known_iterable(values, kind), Schema(kind, nullable)


def _convert(cells, kinds, kind, first_record, column, name):
    for record, (text, mode) in enumerate(zip(cells, kinds, strict=True), first_record):
        try:
            if mode is int:
                value = int(text)
                if kind is float:
                    value = exact_numeric_promotion(value, float)
            elif mode is float:
                value = _parse_float(text)
            else:
                value = text
        except (ValueError, OverflowError) as exc:
            raise SerifValueError(
                f"CSV record {record}, column {column} ({name!r}): {exc} "
                "Use infer=False to keep the original text."
            ) from exc
        yield value


def _parse_float(value):
    number = float(value)
    if not math.isfinite(number):
        raise SerifValueError("Float overflow.")
    if number == 0.0:
        # Exponent digits do not make a zero significand nonzero.
        significand = value.lower().partition("e")[0]
        if any(digit in "123456789" for digit in significand):
            raise SerifValueError("Float underflow to zero.")
    return number
