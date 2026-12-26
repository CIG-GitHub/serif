"""Table composition preserves snapshots and updates aliases only on assignment."""

import pytest

from serif import SerifTypeError, SerifValueError, Table, Vector


def test_composition_and_assignment_have_distinct_identity():
    t = alias = Table({'x': [1, 2]}, name='source')
    column, row, snapshot = t.x, t[0], t.copy()
    incoming = Vector([3, 4], name='y')
    wider = t >> incoming
    assert t.column_names() == ['x']
    t >>= incoming
    assert t is alias
    assert alias.to_dict() == wider.to_dict()
    longer = t << t
    assert len(t) == 2
    t <<= t
    assert t is alias
    assert t.table_name == 'source'
    assert alias.to_dict() == longer.to_dict() == {'x': [1, 2, 1, 2], 'y': [3, 4, 3, 4]}
    assert list(column) == [1, 2]
    assert list(row) == [1]
    assert snapshot.to_dict() == {'x': [1, 2]}
    assert list(incoming) == [3, 4]
    with pytest.raises(SerifTypeError):
        t.y[0] = 99


def test_batch_adopts_new_columns_and_rows():
    t = Table({'x': [1]})
    with t.batch() as m:
        m >>= {'y': [2]}
        m.y[0] = 3
        m <<= Table({'x': [4], 'y': [5]})
        m.x[1] = 6
    assert m is t
    assert t.to_dict() == {'x': [1, 6], 'y': [3, 5]}
    with pytest.raises(SerifTypeError):
        t.x[0] = 99


def test_failed_append_leaves_alias_unchanged():
    t = alias = Table({'x': [1]})
    with pytest.raises(SerifValueError):
        t >>= {'y': [2], 'z': [3, 4]}
    with pytest.raises(SerifValueError):
        t <<= Table({'x': [2], 'y': [3]})
    assert t is alias
    assert t.to_dict() == {'x': [1]}


def test_empty_table_adopts_row_count():
    t = alias = Table()
    t >>= Table()
    t >>= {'x': [1, 2]}
    assert t is alias
    assert alias.shape == (2, 1)
    assert list(alias.x) == [1, 2]


def test_input_iterator_cannot_bypass_freeze():
    t = Table({'x': [1]})

    def values():
        t.freeze()
        yield 2

    with pytest.raises(SerifTypeError, match="frozen"):
        t >>= {'y': values()}
    assert t.column_names() == ['x']
