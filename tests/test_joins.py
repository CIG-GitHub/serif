import pytest
from serif import Vector
from serif import Table
from serif.errors import SerifTypeError


def test_inner_join_basic():
	"""Test basic inner join with single key"""
	left = Table({
		'id': [1, 2, 3],
		'name': ['Alice', 'Bob', 'Charlie']
	})
	right = Table({
		'id': [2, 3, 4],
		'age': [25, 30, 35]
	})
	
	result = left.inner_join(right, left_on='id', right_on='id')

	assert len(result) == 2
	assert list(result['name']) == ['Bob', 'Charlie']
	assert list(result['age']) == [25, 30]
	assert list(result['id']) == [2, 3]  # key column de-duped: single 'id' from left


def test_inner_join_multi_key():
	"""Test inner join with composite keys"""
	left = Table({
		'customer_id': [1, 1, 2],
		'date': ['2023-01-01', '2023-01-02', '2023-01-01'],
		'amount': [100, 200, 300]
	})
	right = Table({
		'customer_id': [1, 2, 1],
		'date': ['2023-01-01', '2023-01-01', '2023-01-03'],
		'status': ['active', 'active', 'inactive']
	})
	
	result = left.inner_join(
		right,
		left_on=['customer_id', 'date'],
		right_on=['customer_id', 'date']
	)

	assert len(result) == 2
	assert list(result['amount']) == [100, 300]
	assert list(result['status']) == ['active', 'active']


def test_join_left():
	"""Test left join preserves all left rows"""
	left = Table({
		'id': [1, 2, 3],
		'name': ['Alice', 'Bob', 'Charlie']
	})
	right = Table({
		'id': [2, 4],
		'age': [25, 35]
	})
	
	result = left.left_join(right, left_on='id', right_on='id')

	assert len(result) == 3
	assert list(result['name']) == ['Alice', 'Bob', 'Charlie']
	assert list(result['age']) == [None, 25, None]


def test_full_join():
	"""Test full outer join includes all rows from both tables"""
	left = Table({
		'id': [1, 2],
		'left_val': ['A', 'B']
	})
	right = Table({
		'id': [2, 3],
		'right_val': ['X', 'Y']
	})
	
	result = left.full_join(right, left_on='id', right_on='id')

	assert len(result) == 3
	# Check that we have rows for id 1, 2, and 3
	assert None in list(result['left_val'])  # id=3 has no left match
	assert None in list(result['right_val'])  # id=1 has no right match


def test_many_to_one_cardinality():
	"""Test that many_to_one default catches duplicate right keys"""
	left = Table({
		'order_id': [1, 2, 3],
		'customer_id': [100, 100, 200]
	})
	right = Table({
		'customer_id': [100, 100, 200],  # Duplicate 100!
		'name': ['Alice', 'Alice2', 'Bob']
	})
	
	with pytest.raises(ValueError, match="expect_right_unique=True violated.*right side has duplicate key"):
		left.inner_join(right, left_on='customer_id', right_on='customer_id')


def test_one_to_one_cardinality():
	"""Test that one_to_one catches duplicates on both sides"""
	left = Table({
		'id': [1, 1, 2],  # Duplicate 1!
		'left_val': ['A', 'A2', 'B']
	})
	right = Table({
		'id': [1, 2],
		'right_val': ['X', 'Y']
	})
	
	with pytest.raises(ValueError, match="expect_left_unique=True violated.*left side has duplicate key"):
		left.inner_join(right, left_on='id', right_on='id', expect_left_unique=True, expect_right_unique=True)


def test_many_to_many_allows_duplicates():
	"""Test that many_to_many allows duplicates on both sides"""
	left = Table({
		'key': [1, 1, 2],
		'left_val': ['A', 'B', 'C']
	})
	right = Table({
		'key': [1, 1, 2],
		'right_val': ['X', 'Y', 'Z']
	})
	
	result = left.inner_join(right, left_on='key', right_on='key', expect_left_unique=False, expect_right_unique=False)

	# 1 matches 1 twice = 4 combinations (A-X, A-Y, B-X, B-Y)
	# 2 matches 2 once = 1 combination (C-Z)
	assert len(result) == 5


def test_one_to_many_cardinality():
	"""Test that one_to_many allows multiple right matches per left"""
	left = Table({
		'id': [1, 2],
		'name': ['Alice', 'Bob']
	})
	right = Table({
		'id': [1, 1, 2],
		'order': ['Order1', 'Order2', 'Order3']
	})
	
	result = left.inner_join(right, left_on='id', right_on='id', expect_left_unique=True, expect_right_unique=False)

	assert len(result) == 3
	assert list(result['name']) == ['Alice', 'Alice', 'Bob']
	assert list(result['order']) == ['Order1', 'Order2', 'Order3']


def test_join_empty_result():
	"""Test that join with no matches returns empty table"""
	left = Table({
		'id': [1, 2],
		'val': ['A', 'B']
	})
	right = Table({
		'id': [3, 4],
		'val': ['X', 'Y']
	})
	
	with pytest.warns(UserWarning, match="Duplicate column name 'val'"):
		result = left.inner_join(right, left_on='id', right_on='id')
	
	assert len(result) == 0


def test_join_preserves_column_names():
	"""Test that column names are preserved after join"""
	left = Table({
		'customer_id': [1, 2],
		'order_total': [100, 200]
	})
	right = Table({
		'id': [1, 2],
		'customer_name': ['Alice', 'Bob']
	})
	
	result = left.inner_join(right, left_on='customer_id', right_on='id')
	
	# Check column names are accessible
	assert list(result.customer_id) == [1, 2]
	assert list(result.order_total) == [100, 200]
	assert list(result.customer_name) == ['Alice', 'Bob']


def test_left_join_with_multiple_right_matches():
	"""Test left join when right side has multiple matches (many_to_many)"""
	left = Table({
		'id': [1],
		'name': ['Alice']
	})
	right = Table({
		'id': [1, 1],
		'order': ['Order1', 'Order2']
	})
	
	result = left.left_join(right, left_on='id', right_on='id', expect_left_unique=True, expect_right_unique=False)

	assert len(result) == 2
	assert list(result['name']) == ['Alice', 'Alice']
	assert list(result['order']) == ['Order1', 'Order2']


def test_full_join_no_matches():
	"""Test full join when no keys match"""
	left = Table({
		'id': [1, 2],
		'left_val': ['A', 'B']
	})
	right = Table({
		'id': [3, 4],
		'right_val': ['X', 'Y']
	})
	
	result = left.full_join(right, left_on='id', right_on='id')

	assert len(result) == 4
	# All left_val should have 2 values and 2 Nones
	assert list(result['left_val']).count(None) == 2
	# All right_val should have 2 values and 2 Nones
	assert list(result['right_val']).count(None) == 2


def test_full_join_shared_key_keeps_right_only_keys():
	"""The de-duplicated key carries the right key on right-only rows"""
	left = Table({'id': [1, 2], 'left_val': ['A', 'B']})
	right = Table({'id': [2, 3], 'right_val': ['X', 'Y']})

	result = left.full_join(right, left_on='id', right_on='id')

	assert result.column_names() == ['id', 'left_val', 'right_val']
	assert list(result['id']) == [1, 2, 3]
	assert list(result['left_val']) == ['A', 'B', None]
	assert list(result['right_val']) == [None, 'X', 'Y']


def test_full_join_shared_key_null_keys_stay_null():
	"""Null keys never match, so each side's null row keeps its own null"""
	left = Table({'id': [1, None], 'left_val': ['A', 'B']})
	right = Table({'id': [None, 3], 'right_val': ['X', 'Y']})

	result = left.full_join(right, left_on='id', right_on='id')

	rows = sorted(
		zip(result['id'], result['left_val'], result['right_val']),
		key=lambda row: (row[1] is None, row[1] or '', row[2] or ''),
	)
	assert rows == [
		(1, 'A', None),
		(None, 'B', None),
		(None, None, 'X'),
		(3, None, 'Y'),
	]


def test_full_join_shared_multi_key_keeps_right_only_keys():
	"""Every shared key component is filled from the right-only row"""
	left = Table({'a': [1, 1], 'b': ['x', 'y'], 'v': [10, 20]})
	right = Table({'a': [1, 2], 'b': ['y', 'z'], 'w': [30, 40]})

	result = left.full_join(right, left_on=['a', 'b'], right_on=['a', 'b'])

	assert result.column_names() == ['a', 'b', 'v', 'w']
	assert list(zip(result['a'], result['b'])) == [(1, 'x'), (1, 'y'), (2, 'z')]
	assert list(result['v']) == [10, 20, None]
	assert list(result['w']) == [None, 30, 40]


@pytest.mark.parametrize('make_key', [int, str])
def test_full_join_shared_key_keeps_right_only_keys_at_scale(make_key):
	"""Large int and string keys take the accelerated probes"""
	n = 5000
	left = Table({'id': [make_key(i) for i in range(n)], 'lv': list(range(n))})
	right = Table({
		'id': [make_key(i) for i in range(n // 2, n + n // 2)],
		'rv': list(range(n)),
	})

	result = left.full_join(right, left_on='id', right_on='id')

	assert len(result) == n + n // 2
	assert sorted(result['id'], key=int) == [make_key(i) for i in range(n + n // 2)]
	assert result['id'].count() == len(result)


def test_join_different_column_names():
	"""Test join where left and right use different column names"""
	left = Table({
		'user_id': [1, 2, 3],
		'name': ['Alice', 'Bob', 'Charlie']
	})
	right = Table({
		'customer_id': [2, 3, 4],
		'purchases': [5, 10, 15]
	})
	
	result = left.inner_join(right, left_on='user_id', right_on='customer_id')
	
	assert len(result) == 2
	assert list(result['name']) == ['Bob', 'Charlie']
	assert list(result['purchases']) == [5, 10]


def test_join_with_Vector_columns():
	"""Test join using Vector columns directly (t.col_name syntax)"""
	left = Table({'id': [1, 2]})
	right = Table({'id': [2, 3]})

	result = left.inner_join(right, left_on=left.id, right_on=right.id)

	assert len(result) == 1
	assert list(result['id']) == [2]  # key de-duped: single 'id' from left


def test_join_multi_key_with_Vectors():
	"""Test multi-key join using t.col_name Vector syntax"""
	left = Table({
		'a': [1, 1, 2],
		'b': [10, 20, 10],
		'val': ['x', 'y', 'z']
	})
	right = Table({
		'a': [1, 2, 1],
		'b': [10, 10, 30],
		'data': ['p', 'q', 'r']
	})

	result = left.inner_join(right, left_on=[left.a, left.b], right_on=[right.a, right.b])

	assert len(result) == 2
	assert list(result['val']) == ['x', 'z']
	assert list(result['data']) == ['p', 'q']


def test_join_key_validation_length_mismatch():
	"""Test that mismatched left_on/right_on lengths raise error"""
	left = Table({'id': [1, 2], 'date': ['a', 'b']})
	right = Table({'id': [2, 3]})
	
	with pytest.raises(ValueError, match="same length"):
		left.inner_join(right, left_on=['id', 'date'], right_on=['id'])


def test_join_key_validation_missing_column():
	"""Test that non-existent column names raise error"""
	left = Table({'id': [1, 2]})
	right = Table({'id': [2, 3]})
    
	from serif.errors import SerifKeyError
	with pytest.raises(SerifKeyError):
		left.inner_join(right, left_on='missing_col', right_on='id')


def test_join_with_computed_keys():
	"""Test that float columns are rejected as join keys"""
	left = Table({
		'price': [100.0, 200.0, 300.0],
		'name': ['A', 'B', 'C']
	})
	right = Table({
		'price_with_tax': [108.0, 216.0, 324.0],
		'quantity': [1, 2, 3]
	})
	
	# Float keys should be rejected due to precision issues
	with pytest.raises(SerifTypeError, match="Invalid join key dtype 'float'"):
		left.inner_join(right, left_on=left['price'] * 1.08, right_on=right['price_with_tax'])


def test_join_with_constant_vector():
	"""Test joining with a constant Vector (broadcast join pattern)"""
	left = Table({
		'id': [1, 2],
		'val': ['x', 'y']
	})
	right = Table({
		'flag': [1, 1, 1],
		'data': ['a', 'b', 'c']
	})
	
	# Create constant vector matching left table length
	constant_key = Vector([1, 1])
	
	# This creates a cartesian-like product where every left row matches every right row
	result = left.inner_join(right, left_on=constant_key, right_on=right['flag'], expect_left_unique=False, expect_right_unique=False)
	
	assert len(result) == 6  # 2 left rows * 3 right rows


def test_join_sanitized_column_name_lookup():
	"""Test that string lookup works with both exact and sanitized names"""
	left = Table({
		'Customer ID': [1, 2, 3],
		'Name': ['Alice', 'Bob', 'Charlie']
	})
	right = Table({
		'CUSTOMER_ID': [2, 3, 4],
		'Age': [25, 30, 35]
	})
	
	# Should find column using sanitized name (case-insensitive)
	with pytest.warns(UserWarning, match="Duplicate column name 'customer_id'.*from 'Customer ID' and 'CUSTOMER_ID'"):
		result = left.inner_join(right, left_on='customer_id', right_on='customer_id')

	assert len(result) == 2
	assert list(result['Name']) == ['Bob', 'Charlie']


def test_join_key_wrong_length_left():
	"""Test that left_on Vector with wrong length raises error"""
	left = Table({'id': [1, 2, 3]})
	right = Table({'id': [2, 3]})
	
	# Create Vector with wrong length
	wrong_length_key = Vector([1, 2])  # Length 2, but left table has 3 rows
	
	with pytest.raises(ValueError, match="Left join key.*has length 2.*left table has 3 rows"):
		left.inner_join(right, left_on=wrong_length_key, right_on=right.id)


def test_join_key_wrong_length_right():
	"""Test that right_on Vector with wrong length raises error"""
	left = Table({'id': [1, 2]})
	right = Table({'id': [2, 3, 4]})
	
	# Create Vector with wrong length
	wrong_length_key = Vector([1, 2])  # Length 2, but right table has 3 rows
	
	with pytest.raises(ValueError, match="Right join key.*has length 2.*right table has 3 rows"):
		left.inner_join(right, left_on=left.id, right_on=wrong_length_key)


def test_join_unhashable_object_key_keeps_context():
	left_key = Vector([[1]], name='key').to_object()
	right_key = Vector([[1]], name='key').to_object()
	left = Table([left_key])
	right = Table([right_key])

	with pytest.raises(
		SerifTypeError,
		match="Join key value in 'key' at row 0 is not hashable: list",
	):
		left.inner_join(right, 'key', 'key')


@pytest.mark.parametrize(
	"flavor, expected_left, expected_right",
	[
		("inner_join", ["left-match"], ["right-match"]),
		(
			"left_join",
			["left-match", "left-null-1", "left-null-2"],
			["right-match", None, None],
		),
		(
			"full_join",
			["left-match", "left-null-1", "left-null-2", None, None],
			["right-match", None, None, "right-null-1", "right-null-2"],
		),
	],
)
def test_null_keys_never_match_and_do_not_violate_uniqueness(
	flavor,
	expected_left,
	expected_right,
):
	left = Table({
		'key': [1, None, None],
		'left_value': ['left-match', 'left-null-1', 'left-null-2'],
	})
	right = Table({
		'key': [1, None, None],
		'right_value': ['right-match', 'right-null-1', 'right-null-2'],
	})

	result = getattr(left, flavor)(
		right,
		'key',
		'key',
		expect_left_unique=True,
		expect_right_unique=True,
	)

	assert list(result.left_value) == expected_left
	assert list(result.right_value) == expected_right


def test_composite_join_key_with_any_null_component_never_matches():
	left = Table({
		'a': [1, None, 2, None],
		'b': ['x', 'x', None, None],
		'left_value': ['match', 'null-a', 'null-b', 'both-null'],
	})
	right = Table({
		'a': [1, None, 2, None],
		'b': ['x', 'x', None, None],
		'right_value': ['match', 'null-a', 'null-b', 'both-null'],
	})

	result = left.inner_join(
		right,
		['a', 'b'],
		['a', 'b'],
		expect_left_unique=True,
		expect_right_unique=True,
	)

	assert list(result.left_value) == ['match']
	assert list(result.right_value) == ['match']


def test_join_multi_key_computed():
	"""Test multi-key join with mix of columns and computed values"""
	left = Table({
		'year': [2023, 2023, 2024],
		'month': [1, 2, 1],
		'amount': [100, 200, 300]
	})
	right = Table({
		'period_code': [202301, 202302, 202401],
		'budget': [150, 250, 350]
	})
	
	# Compute YYYYMM code from year and month
	left_period = left.year * 100 + left.month
	
	result = left.inner_join(right, left_on=left_period, right_on=right.period_code)
	
	assert len(result) == 3
	assert list(result['amount']) == [100, 200, 300]
	assert list(result['budget']) == [150, 250, 350]







@pytest.mark.parametrize('flavor', ['inner_join', 'left_join'])
def test_identity_join_shares_storage_and_isolates_batch_edits(flavor):
    left = Table({'k': [2, 1, 2], 'v': [10, None, 30]})
    right = Table({'k': [1, 2], 'tier': [4, 5]})
    result = getattr(left, flavor)(right, 'k', 'k')
    assert result.k._storage is left.k._storage
    assert result.v._storage is left.v._storage
    assert list(result.tier) == [5, 4, 5]
    with left.batch():
        snapshot = getattr(left, flavor)(right, 'k', 'k')
        left.v[1] = 20
    assert list(snapshot.v) == list(result.v) == [10, None, 30]
    with result.batch():
        result.v[0] = 99
    assert list(left.v) == [10, 20, 30]


def test_equal_length_join_with_missing_and_duplicate_matches():
    left = Table({'k': [1, 2], 'v': [10, 20]})
    right = Table({'k': [2, 2], 'tier': [4, 5]})
    result = left.inner_join(right, 'k', 'k', expect_right_unique=False)
    assert list(result.v) == [20, 20]
