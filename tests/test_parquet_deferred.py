"""Footer-backed Parquet materialization and mask pushdown."""

import subprocess
import struct
import sys
import textwrap
from array import array

import pytest

from serif import Table, read_parquet
from serif.errors import SerifIndexError, SerifKeyError, SerifValueError
from serif.table import MaskedTable
import serif.io.parquet as parquet
from serif.io._parquet_format import (
    _MAGIC, _CODEC_UNCOMPRESSED, _REP_REQUIRED, _T_INT64, _enc_column_chunk,
    _enc_column_metadata, _enc_data_page_header, _enc_file_metadata, _enc_page_header,
    _enc_row_group, _enc_schema_element,
)


@pytest.fixture(autouse=True)
def _pure_reader(monkeypatch):
    monkeypatch.setattr(parquet, '_USE_ARROW', False)


def _write_table(path):
    Table({
        'a': [1, 2, 3, 4],
        'b': [10, 20, 30, 40],
        's': ['w', 'x', 'y', 'z'],
    }).to_parquet(str(path))


def test_pyarrow_import_waits_for_column_data(tmp_path):
    path = tmp_path / 'table.parquet'
    _write_table(path)
    program = textwrap.dedent(
        """
        import builtins
        import sys

        real_import = builtins.__import__
        state = {'allow': False, 'attempted': False}

        def guarded_import(name, *args, **kwargs):
            if name == 'pyarrow' or name.startswith('pyarrow.'):
                state['attempted'] = True
                if not state['allow']:
                    raise AssertionError('PyArrow imported during metadata access')
            return real_import(name, *args, **kwargs)

        builtins.__import__ = guarded_import

        import serif

        assert not state['attempted']
        table = serif.read_parquet(sys.argv[1])
        assert table.column_names() == ['a', 'b', 's']
        assert table.shape == (4, 3)
        assert not state['attempted']

        state['allow'] = True
        assert list(table.a) == [1, 2, 3, 4]
        assert state['attempted']
        """
    )

    subprocess.run(
        [sys.executable, '-c', program, str(path)],
        check=True,
    )


def _write_two_row_groups(path):
    buf = bytearray(_MAGIC)
    row_groups = []
    for a_values, b_values in (([1, 2], [10, 20]), ([3, 4], [30, 40])):
        chunks = []
        total = 0
        for name, values in (('a', a_values), ('b', b_values)):
            body = array('q', values).tobytes()
            header = _enc_page_header(
                len(body), len(body), _enc_data_page_header(len(values)))
            page = header + body
            offset = len(buf)
            buf.extend(page)
            meta = _enc_column_metadata(
                _T_INT64, None, name, _CODEC_UNCOMPRESSED,
                len(values), len(page), len(page), offset, False)
            chunks.append(_enc_column_chunk(meta, offset))
            total += len(page)
        row_groups.append(_enc_row_group(chunks, total, len(a_values)))

    schema = [
        _enc_schema_element(
            'schema', None, None, _REP_REQUIRED, num_children=2),
        _enc_schema_element('a', _T_INT64, None, _REP_REQUIRED),
        _enc_schema_element('b', _T_INT64, None, _REP_REQUIRED),
    ]
    footer = _enc_file_metadata(schema, row_groups, 4)
    buf.extend(footer)
    buf.extend(struct.pack('<I', len(footer)))
    buf.extend(_MAGIC)
    path.write_bytes(bytes(buf))


@pytest.mark.parametrize('reader', [read_parquet, parquet._read_parquet_eager])
def test_readers_reject_inconsistent_row_group_counts(tmp_path, reader):
    schema = [
        _enc_schema_element('schema', None, None, _REP_REQUIRED, num_children=1),
        _enc_schema_element('x', _T_INT64, None, _REP_REQUIRED),
    ]
    footer = _enc_file_metadata(schema, [_enc_row_group([], 0, 1)], 2)
    path = tmp_path / 'bad_counts.parquet'
    path.write_bytes(_MAGIC + footer + struct.pack('<I', len(footer)) + _MAGIC)
    with pytest.raises(SerifValueError, match='row-group counts total 1'):
        reader(path)


def test_read_is_footer_only_and_schema_view_is_free(tmp_path, monkeypatch):
    path = tmp_path / 'table.parquet'
    _write_table(path)

    def forbidden(*args, **kwargs):
        raise AssertionError('column data was read')

    monkeypatch.setattr(parquet._ParquetSource, 'load_column', forbidden)
    result = read_parquet(path)

    assert isinstance(result, Table)
    assert type(result) is parquet._ParquetTable
    assert len(result) == 4
    assert result.shape == (4, 3)
    assert result.column_names() == ['a', 'b', 's']
    assert {'a', 'b', 's'} <= set(dir(result))
    assert '.a' in repr(result._)
    assert result._mat is None
    assert result._gathered == {}


def test_wide_repr_loads_only_displayed_parquet_columns(
        tmp_path, monkeypatch):
    path = tmp_path / 'wide.parquet'
    Table({f'c{i}': [i, i + 100] for i in range(12)}).to_parquet(path)
    calls = []
    original = parquet._ParquetSource.load_column

    def spy(self, idx, mask=None):
        calls.append((idx, mask))
        return original(self, idx, mask)

    monkeypatch.setattr(parquet._ParquetSource, 'load_column', spy)
    result = read_parquet(path)

    rendered = repr(result)

    displayed = [0, 1, 2, 3, 4, 7, 8, 9, 10, 11]
    assert calls == [(idx, None) for idx in displayed]
    assert result._mat is None
    assert set(result._gathered) == set(displayed)
    assert 'c0' in rendered
    assert 'c11' in rendered
    assert '...' in rendered


def test_lazy_parquet_cols_out_of_range_raises_exact_serif_index_error(tmp_path):
    path = tmp_path / 'table.parquet'
    _write_table(path)
    result = read_parquet(path)

    with pytest.raises(SerifIndexError) as exc:
        result.cols(len(result.column_names()))

    assert type(exc.value) is SerifIndexError
    assert result._mat is None
    assert result._gathered == {}


@pytest.mark.parametrize("masked", [False, True])
def test_column_lookup_uses_metadata_until_a_valid_read(tmp_path, masked):
    path = tmp_path / 'table.parquet'
    _write_table(path)
    table = read_parquet(path)
    if masked:
        table = table[[True, False, True, False]]

    assert table.shape == (2 if masked else 4, 3)
    assert table.column_names() == ['a', 'b', 's']
    with pytest.raises(AttributeError):
        _ = table.unknown
    with pytest.raises(SerifKeyError):
        _ = table['unknown']
    with pytest.raises(SerifIndexError):
        table.cols(-4)
    assert table._mat is None and not table._gathered

    assert table.cols(-2) is table.b is table['b'] is table.cols(1)
    assert set(table._gathered) == {1}
    assert table._mat is None


def test_valid_position_preserves_loader_error(tmp_path, monkeypatch):
    path = tmp_path / 'table.parquet'
    _write_table(path)

    def fail(self, idx, mask=None):
        raise IndexError("decoder failed")

    monkeypatch.setattr(parquet._ParquetSource, 'load_column', fail)
    table = read_parquet(path)
    with pytest.raises(IndexError, match="decoder failed"):
        table.cols(1)
    assert table._mat is None and not table._gathered


def test_column_access_loads_once_and_does_not_latch(tmp_path, monkeypatch):
    path = tmp_path / 'table.parquet'
    _write_table(path)
    calls = []
    original = parquet._ParquetSource.load_column

    def spy(self, idx, mask=None):
        calls.append((idx, mask))
        return original(self, idx, mask)

    monkeypatch.setattr(parquet._ParquetSource, 'load_column', spy)
    result = read_parquet(path)

    assert list(result.b) == [10, 20, 30, 40]
    assert result.b is result.b
    assert calls == [(1, None)]
    assert result._mat is None
    assert set(result._gathered) == {1}


def test_boolean_mask_reaches_remaining_parquet_columns(tmp_path, monkeypatch):
    path = tmp_path / 'table.parquet'
    _write_table(path)
    calls = []
    original = parquet._ParquetSource.load_column

    def spy(self, idx, mask=None):
        calls.append((idx, mask is not None))
        return original(self, idx, mask)

    monkeypatch.setattr(parquet._ParquetSource, 'load_column', spy)
    source = read_parquet(path)
    selected = source[source.a > 2]

    assert type(selected) is MaskedTable
    assert list(selected.b) == [30, 40]
    assert calls == [(0, False), (1, True)]
    assert source._mat is None
    assert selected._mat is None
    assert set(selected._gathered) == {1}


def test_chained_masks_load_only_touched_parquet_columns(
        tmp_path, monkeypatch):
    path = tmp_path / 'table.parquet'
    _write_table(path)
    calls = []
    original = parquet._ParquetSource.load_column

    def spy(self, idx, mask=None):
        calls.append(idx)
        return original(self, idx, mask)

    monkeypatch.setattr(parquet._ParquetSource, 'load_column', spy)
    source = read_parquet(path)
    first = source[source.a > 1]
    second = first[first.b < 40]

    assert type(second) is MaskedTable
    assert first._mat is None
    assert list(second.s) == ['x', 'y']
    assert calls == [0, 1, 2]                # a, b for the masks; s once
    assert list(second.a) == [2, 3]          # a reused from source's cache
    assert calls == [0, 1, 2]


def test_pure_mask_filter_does_not_require_numpy(tmp_path, monkeypatch):
    from serif._vector._numpy import selection as numpy_selection

    path = tmp_path / 'table.parquet'
    Table({
        'a': [1, 2, 3, 4],
        'b': [None, 20, None, 40],
    }).to_parquet(str(path))
    monkeypatch.setattr(numpy_selection, '_USE_NUMPY', False)

    source = read_parquet(path)
    selected = source[source.a > 1]

    assert list(selected.b) == [20, None, 40]
    assert source._mat is None
    assert selected._mat is None


def test_all_false_row_group_is_not_decoded_for_payload(tmp_path, monkeypatch):
    path = tmp_path / 'groups.parquet'
    _write_two_row_groups(path)
    decoded = []
    original = parquet._read_column_chunk

    def spy(*args, **kwargs):
        decoded.append(kwargs['col_name'])
        return original(*args, **kwargs)

    monkeypatch.setattr(parquet, '_read_column_chunk', spy)
    source = read_parquet(path)
    selected = source[source.a > 2]
    assert decoded == ['a', 'a']

    decoded.clear()
    assert list(selected.b) == [30, 40]
    assert decoded == ['b']


def test_mask_capture_survives_source_table_mutation(tmp_path):
    path = tmp_path / 'table.parquet'
    _write_table(path)
    source = read_parquet(path)
    selected = source[source.a > 2]

    source[2, 'b'] = 999

    assert list(source.b) == [10, 20, 999, 40]
    assert list(selected.b) == [30, 40]


def test_changed_file_raises_instead_of_reading_different_data(tmp_path):
    path = tmp_path / 'table.parquet'
    _write_table(path)
    source = read_parquet(path)
    path.write_bytes(path.read_bytes() + b'changed')

    with pytest.raises(SerifValueError, match='changed after read_parquet'):
        list(source.a)


@pytest.mark.parametrize("masked", [False, True])
def test_deferred_column_identity_and_snapshot_after_latch(tmp_path, masked):
    path = tmp_path / 'table.parquet'
    _write_table(path)
    parent = read_parquet(path)
    if masked:
        parent = parent[parent.a > 1]

    cached = parent.b
    assert parent.cols(-2) is cached
    assert set(parent._gathered) == {1}
    child = parent[cached > 20]
    assert parent._mat is None

    assert parent.cols()[1] is cached
    assert parent._loader is None
    parent[-1, 'b'] = 999
    parent[-1, 's'] = 'changed'
    assert list(child.b) == [30, 40]
    assert list(child.s) == ['y', 'z']
