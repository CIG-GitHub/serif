"""CSV reading utilities for Vector/Table."""

import csv
import math
import os
import re
from typing import TextIO

from .._vector.dtype import Schema
from .._vector.dtype import exact_numeric_promotion
from .._vector.dtype import promote_kinds
from .._vector.storage import storage_from_known_iterable
from .._validation import require_bool
from .._validation import require_table_shape
from ..errors import SerifValueError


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
            return _read_csv_from_file(f, delimiter, has_header, infer)
    return _read_csv_from_file(file, delimiter, has_header, infer)


def _records(file_obj, delimiter):
    """Keep logical record numbers separate from physical line numbers."""
    reader = csv.reader(file_obj, delimiter=delimiter, strict=True)
    number = 0
    while True:
        start = reader.line_num + 1
        number += 1
        try:
            row = next(reader)
        except StopIteration:
            return
        except csv.Error as exc:
            lines = _lines(start, reader.line_num)
            raise SerifValueError(f"CSV record {number}, {lines}: {exc}") from exc
        yield number, start, reader.line_num, row


def _lines(start, end):
    return f"line {start}" if start == end else f"lines {start}-{end}"


def _read_csv_from_file(file_obj: TextIO, delimiter: str, has_header: bool, infer: bool):
    """Read CSV data from an open file object."""
    from ..table import Table
    from ..vector import Vector

    records = _records(file_obj, delimiter)
    first = next(records, None)
    if first is None:
        return Table()
    first_row = first[3]

    # Determine the header from the first record, then accumulate every data
    # cell directly into its column's raw builder.
    if has_header:
        header = first_row
        raw_columns = [[] for _ in header]
        has_data = False
    else:
        # Generate default column names: col_0, col_1, etc.
        header = [f"col_{i}" for i in range(len(first_row))]
        raw_columns = [[cell] for cell in first_row]
        has_data = True

    num_cols = len(header)
    if has_data:
        require_table_shape(1, num_cols)

    for row_num, start, end, row in records:
        if not num_cols:
            require_table_shape(1, num_cols)
        row_width = len(row)
        if row_width > num_cols:
            raise SerifValueError(
                f"Row {row_num} has {row_width} fields, but the header has "
                f"{num_cols} columns. CSV {_lines(start, end)}."
            )

        for col_idx, cell in enumerate(row):
            raw_columns[col_idx].append(cell)
        for col_idx in range(row_width, num_cols):
            raw_columns[col_idx].append(None)
        has_data = True

    if not has_data and infer:
        # Header only, no data
        empty_columns = [Vector(name=col) for col in header]
        return Table._from_columns_nocopy(empty_columns)

    columns = []

    for col_idx, raw_cells in enumerate(raw_columns):
        if infer:
            dtype, identifier_mode = _classify_column(raw_cells)
            cells = _normalized_cells(
                raw_cells, identifier_mode, dtype.kind, 2 if has_header else 1,
                col_idx + 1, header[col_idx],
            )
        else:
            dtype = Schema(str, None in raw_cells)
            cells = raw_cells
        storage = storage_from_known_iterable(cells, dtype.kind)
        del cells
        raw_columns[col_idx] = None
        del raw_cells
        column = Vector._from_storage(
            storage,
            dtype,
            name=header[col_idx],
        )
        column.vector_name = header[col_idx]
        columns.append(column)

    return Table._from_columns_nocopy(columns)


# A cell is numeric only if it LOOKS like a number: optional sign, ASCII
# digits, optional decimal point, optional exponent. Deliberately narrower
# than what int()/float() accept — Python-literal quirks that a CSV cell
# almost never means (underscores in "1_000", words like "nan"/"inf",
# non-ASCII digits) must stay strings.
_NUMERIC_RE = re.compile(r'^[+-]?(\d+(\.\d*)?|\.\d+)([eE][+-]?\d+)?$', re.ASCII)
_IDENTIFIER = object()


def _cell_inference_mode(value: str):
    """Return None, a scalar kind, or the leading-zero identifier sentinel."""
    if not value or value.strip() == '':
        return None

    value = value.strip()
    if not _NUMERIC_RE.match(value):
        return str

    digits = value.lstrip('+-')
    if digits.isdigit():
        if len(digits) > 1 and digits[0] == '0':
            return _IDENTIFIER
        return int

    return float


def _classify_column(raw_cells):
    """Resolve final dtype and identifier handling without retaining conversions."""
    kind = None
    nullable = False
    identifier_mode = False

    for raw_cell in raw_cells:
        mode = None if raw_cell is None else _cell_inference_mode(raw_cell)
        if mode is None:
            nullable = True
            continue

        if mode is _IDENTIFIER:
            identifier_mode = True
            value_kind = str
        else:
            value_kind = mode

        if kind is None:
            kind = value_kind
        elif kind is not object and value_kind is not kind:
            promoted_kind = promote_kinds(kind, value_kind)
            if promoted_kind is None:
                kind = object
            else:
                kind = promoted_kind

    if identifier_mode:
        kind = str
    elif kind is None:
        kind = object
        nullable = True

    return Schema(kind, nullable), identifier_mode


def _normalized_cells(raw_cells, identifier_mode, kind, first_record, column, name):
    """Convert only after the whole column has been checked for identifiers."""
    for record, raw_cell in enumerate(raw_cells, start=first_record):
        if raw_cell is None:
            yield None
        elif identifier_mode:
            yield raw_cell.strip() or None
        else:
            try:
                value = _infer_type(raw_cell)
                if kind is float and type(value) is int:
                    value = exact_numeric_promotion(value, float)
            except (ValueError, OverflowError) as exc:
                raise SerifValueError(
                    f"CSV record {record}, column {column} ({name!r}): {exc} "
                    "Use infer=False to keep the original text."
                ) from exc
            yield value


def _infer_type(value: str):
    """
    Convert a CSV cell to int, float, None, or leave as string.

    - Empty / whitespace-only cells → None
    - Integer-looking cells → int, EXCEPT leading-zero forms ("0123"),
      which are identifiers — converting would destroy the zeros.
    - Decimal / exponent forms → float
    - Everything else (including "nan"/"inf", "True", dates) → string
    """
    mode = _cell_inference_mode(value)
    if mode is None:
        return None

    value = value.strip()
    if mode is str or mode is _IDENTIFIER:
        return value
    if mode is int:
        return int(value)
    number = float(value)
    if not math.isfinite(number):
        raise SerifValueError("Float overflow.")
    if number == 0.0:
        # Exponent digits do not make a zero significand nonzero.
        significand = value.lower().partition("e")[0]
        if any(digit in "123456789" for digit in significand):
            raise SerifValueError("Float underflow to zero.")
    return number
