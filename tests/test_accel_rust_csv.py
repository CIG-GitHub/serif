"""Check native CSV reads against independently specified values and errors."""

import csv
from io import StringIO

import pytest

from serif import Schema, SerifValueError, read_csv
from serif.io import _csv_rust
from serif.io import csv as reader

pytest.importorskip("serif._rust")


@pytest.mark.parametrize("newline", ["\n", "\r\n"])
def test_integer_blocks_preserve_header_and_bounds(tmp_path, monkeypatch, newline):
    path = tmp_path / "integer.csv"
    source = newline.join(['"a,b","two', 'lines"', '-9223372036854775808,+0',
                           '1,2', '+3,4', '5,9223372036854775807'])
    path.write_bytes(source.encode("utf-8-sig"))
    monkeypatch.setattr(_csv_rust, "_BLOCK_SIZE", 24)

    def unexpected(*args):
        pytest.fail("eligible integer file retried through the general reader")

    monkeypatch.setattr(reader, "_read_csv_from_file", unexpected)
    table = read_csv(path)
    assert table.column_names() == ["a,b", "two" + newline + "lines"]
    assert list(table.cols(0)) == [-(2**63), 1, 3, 5]
    assert list(table.cols(1)) == [0, 2, 4, 2**63 - 1]
    assert table.cols(0).schema() == Schema(int, False)


def test_mixed_file_packs_integer_column_after_csv_decoding(monkeypatch):
    source = StringIO('id,label\n"+1","a,b"\n-2,c\n')
    original = reader._cell_kind

    def check(text):
        assert text not in ("+1", "-2"), "integer column fell back to Python"
        return original(text)

    monkeypatch.setattr(reader, "_cell_kind", check)
    assert read_csv(source).to_dict() == {"id": [1, -2], "label": ["a,b", "c"]}
    assert not source.closed


def test_late_identifier_restarts_from_original_spelling(tmp_path, monkeypatch):
    path = tmp_path / "ids.csv"
    path.write_text("id,n\n" + "+1,2\n" * 1024 + "-003,4\n,5\n", encoding="utf8")
    monkeypatch.setattr(_csv_rust, "_BLOCK_SIZE", 100)
    table = read_csv(path)
    assert list(table.id) == ["+1"] * 1024 + ["-003", None]
    assert table.id.schema() == Schema(str, True)
    assert list(table.n) == [2] * 1024 + [4, 5]


@pytest.mark.parametrize("tail,match", [
    ('"x\ny",2\n1,2,3\n', "Row 6 .*line 7"),
    ('"oops\nunfinished', "record 5, lines 5-6"),
    ('1,1e999\n', "record 5, column 2 .*overflow"),
])
def test_late_failure_has_original_location(tmp_path, monkeypatch, tail, match):
    path = tmp_path / "bad.csv"
    path.write_text("a,b\n" + "1,2\n" * 3 + tail, encoding="utf8")
    monkeypatch.setattr(_csv_rust, "_BLOCK_SIZE", 8)
    with pytest.raises(SerifValueError, match=match):
        read_csv(path)


def test_native_reader_respects_csv_field_limit(tmp_path):
    path = tmp_path / "limited.csv"
    path.write_text("x\n1234\n", encoding="utf8")
    old = csv.field_size_limit(3)
    try:
        with pytest.raises(SerifValueError, match="record 2, line 2"):
            read_csv(path)
    finally:
        csv.field_size_limit(old)
