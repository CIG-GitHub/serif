import keyword

import pytest
from serif import Vector
from serif.naming import _sanitize_user_name
from serif import SerifKeyError, Table


def test_sanitize_simple_name():
	"""Test that simple valid names are lowercased"""
	assert _sanitize_user_name("column") == "column"
	assert _sanitize_user_name("col_1") == "col_1"
	assert _sanitize_user_name("MyColumn") == "mycolumn"


def test_sanitize_spaces():
	"""Test that spaces are replaced with underscores"""
	assert _sanitize_user_name("first name") == "first_name"
	assert _sanitize_user_name("a b c") == "a_b_c"


def test_sanitize_special_chars():
	"""Test that special characters are replaced with underscores"""
	assert _sanitize_user_name("name-with-dashes") == "name_with_dashes"
	assert _sanitize_user_name("price$") == "price"
	assert _sanitize_user_name("percent%") == "percent"
	assert _sanitize_user_name("name@domain") == "name_domain"
	assert _sanitize_user_name("col.with.dots") == "col_with_dots"


def test_sanitize_collapse_underscores():
	"""Test that underscore runs collapse like any other separator run"""
	assert _sanitize_user_name("a__b") == "a_b"
	assert _sanitize_user_name("a___b") == "a_b"
	assert _sanitize_user_name("multiple____underscores") == "multiple_underscores"


def test_sanitize_mixed_separators():
	"""Test that underscores mixed with other separators collapse to one _"""
	assert _sanitize_user_name("total   cost") == "total_cost"
	assert _sanitize_user_name("total _ cost") == "total_cost"
	assert _sanitize_user_name("total_ cost") == "total_cost"
	assert _sanitize_user_name("total (()*_***  cost") == "total_cost"


def test_sanitize_indexed_shape_squeezes():
	"""Test that a user name shaped like name__N squeezes instead of escaping"""
	assert _sanitize_user_name("total_cost__1") == "total_cost_1"
	assert _sanitize_user_name("x__10") == "x_10"


def test_table_duplicates_with_indexed_shape_name():
	"""Test that a real 'name__N' column can't shadow a duplicate accessor"""
	with pytest.warns(UserWarning, match="Duplicate column name 'total_cost'"):
		t = Table({
			"total cost": [1, 2],
			"total_cost": [3, 4],
			"total_cost__1": [5, 6],
		})
	with pytest.raises(SerifKeyError, match="ambiguous"):
		_ = t.total_cost
	with pytest.raises(SerifKeyError, match="ambiguous"):
		_ = t["total_cost__1"]
	assert t.total_cost__0._name == "total cost"
	assert t.total_cost__1._name == "total_cost"
	assert t.total_cost_1._name == "total_cost__1"


def test_sanitize_strip_underscores():
	"""Test that leading/trailing underscores are stripped"""
	assert _sanitize_user_name("_leading") == "leading"
	assert _sanitize_user_name("trailing_") == "trailing"
	assert _sanitize_user_name("_both_") == "both"
	assert _sanitize_user_name("__multiple__") == "multiple"


def test_sanitize_starts_with_digit():
	"""Test that names starting with digits get prefixed with 'c'"""
	assert _sanitize_user_name("123") == "c123"
	assert _sanitize_user_name("2nd_column") == "c2nd_column"
	assert _sanitize_user_name("99problems") == "c99problems"


def test_sanitize_empty_result():
	"""Test that names that become empty return None"""
	assert _sanitize_user_name("") is None
	assert _sanitize_user_name("___") is None
	assert _sanitize_user_name("$$$") is None
	assert _sanitize_user_name("@#$%") is None


def test_sanitize_unicode():
	"""Test that unicode characters are replaced with underscores"""
	assert _sanitize_user_name("naïve") == "na_ve"  # ï becomes _
	assert _sanitize_user_name("café") == "caf"  # é becomes _, trailing _ stripped
	assert _sanitize_user_name("αβγ") is None  # Greek letters → all _ → empty after strip


def test_sanitize_mixed_complexity():
	"""Test complex real-world scenarios"""
	assert _sanitize_user_name("User ID") == "user_id"
	assert _sanitize_user_name("2023-Revenue ($)") == "c2023_revenue"
	assert _sanitize_user_name("__private__var__") == "private_var"
	assert _sanitize_user_name("column.1.data") == "column_1_data"


def test_sanitize_non_string_input():
	"""Test that non-string inputs are converted to strings first"""
	assert _sanitize_user_name(123) == "c123"
	assert _sanitize_user_name(45.67) == "c45_67"
	assert _sanitize_user_name(None) == "none"


def test_sanitize_preserves_valid_python_identifiers():
	"""Test that identifiers are lowercased and sanitized"""
	assert _sanitize_user_name("valid_identifier") == "valid_identifier"
	assert _sanitize_user_name("_private") == "private"  # Leading _ stripped
	assert _sanitize_user_name("CamelCase") == "camelcase"
	assert _sanitize_user_name("snake_case_name") == "snake_case_name"


@pytest.mark.parametrize(
	"name",
	[name for name in keyword.kwlist if keyword.iskeyword(name.lower())],
)
def test_sanitize_unreachable_python_keyword(name):
	assert _sanitize_user_name(name) == f"{name}_"


@pytest.mark.parametrize("name", ["False", "None", "True"])
def test_sanitize_keyword_literal_normalizes_to_reachable_alias(name):
	assert _sanitize_user_name(name) == name.lower()


def test_sanitize_csv_headers():
	"""Test sanitization of typical messy CSV column names"""
	assert _sanitize_user_name("First Name") == "first_name"
	assert _sanitize_user_name("Email Address (Primary)") == "email_address_primary"
	assert _sanitize_user_name("Price ($USD)") == "price_usd"
	assert _sanitize_user_name("Q1 2023 Revenue") == "q1_2023_revenue"



def test_table_getattr_with_spaces():
	"""Test that column names with spaces work via sanitized attribute access"""
	t = Table({
		'first name': [1, 2, 3],
		'last name': [4, 5, 6]
	})
	
	# Original names work with brackets
	assert list(t['first name']) == [1, 2, 3]
	assert list(t['last name']) == [4, 5, 6]
	
	# Sanitized names work with attribute access
	assert list(t.first_name) == [1, 2, 3]
	assert list(t.last_name) == [4, 5, 6]


def test_table_getattr_with_special_chars():
	"""Test that column names with special characters work via sanitized attributes"""
	t = Table({
		'price ($)': [10, 20, 30],
		'count@time': [1, 2, 3],
		'col.with.dots': [4, 5, 6]
	})
	
	# Original names work with brackets
	assert list(t['price ($)']) == [10, 20, 30]
	
	# Sanitized names work with attributes
	assert list(t.price) == [10, 20, 30]
	assert list(t.count_time) == [1, 2, 3]
	assert list(t.col_with_dots) == [4, 5, 6]


def test_table_getitem_sanitized():
	"""Test that __getitem__ accepts both original and sanitized names"""
	t = Table({
		'first name': [1, 2, 3],
		'price ($)': [10, 20, 30]
	})
	
	# Original names
	assert list(t['first name']) == [1, 2, 3]
	assert list(t['price ($)']) == [10, 20, 30]
	
	# Sanitized names also work
	assert list(t['first_name']) == [1, 2, 3]
	assert list(t['price']) == [10, 20, 30]


def test_original_names_resolve_in_every_two_axis_form():
	t = Table({
		'price ($)': [10, 20, 30],
		'count@time': [1, 2, 3],
	})

	assert t[0, 'price ($)'] == 10
	assert t['price ($)', 1] == 20
	assert list(t[:, 'price ($)']) == [10, 20, 30]
	assert t[2, 'price'] == 30

	t[0, ['price ($)', 'count@time']] = [11, 4]
	t['price ($)', 1] = 22

	assert t.to_dict() == {
		'price ($)': [11, 22, 30],
		'count@time': [4, 2, 3],
	}


def test_original_names_resolve_in_column_list_selection():
	t = Table({
		'price ($)': [10, 20, 30],
		'count@time': [1, 2, 3],
		'other': [7, 8, 9],
	})
	mask = Vector([True, None, True])

	selected = t[['count@time', 'price ($)']]
	masked = t[mask, ['count@time', 'price ($)']]

	assert selected.column_names() == ['count@time', 'price ($)']
	assert selected.to_dict() == {
		'count@time': [1, 2, 3],
		'price ($)': [10, 20, 30],
	}
	assert masked.column_names() == ['count@time', 'price ($)']
	assert masked.to_dict() == {
		'count@time': [1, 3],
		'price ($)': [10, 30],
	}


def test_row_missing_original_name_raises_key_error():
	t = Table({'price ($)': [10]})
	with pytest.raises(KeyError, match="missing"):
		_ = t[0, 'missing']


def test_table_dir_sanitized():
	"""Test that __dir__ returns sanitized names for tab completion"""
	t = Table({
		'first name': [1, 2, 3],
		'price ($)': [10, 20, 30],
		'count@time': [4, 5, 6]
	})
	
	dir_names = t.__dir__()
	
	# Sanitized names should appear
	assert 'first_name' in dir_names
	assert 'price' in dir_names
	assert 'count_time' in dir_names
	
	# Original unsanitized names should NOT appear
	assert 'first name' not in dir_names
	assert 'price ($)' not in dir_names


def test_table_unnamed_columns():
	"""Test that unnamed columns get col0_, col1_, etc."""
	col1 = Vector([1, 2, 3])
	col2 = Vector([4, 5, 6])
	col3 = Vector([7, 8, 9])
	t = Table([col1, col2, col3])
	
	# Attribute access with col{idx}_
	assert list(t.col0_) == [1, 2, 3]
	assert list(t.col1_) == [4, 5, 6]
	assert list(t.col2_) == [7, 8, 9]
	
	# __dir__ should show col0_, col1_, col2_
	dir_names = t.__dir__()
	assert 'col0_' in dir_names
	assert 'col1_' in dir_names
	assert 'col2_' in dir_names


def test_table_mixed_named_unnamed():
	"""Test mix of named and unnamed columns"""
	col1 = Vector([1, 2, 3], name='alpha')
	col2 = Vector([4, 5, 6])  # No name
	col3 = Vector([7, 8, 9], name='gamma')
	t = Table([col1, col2, col3])
	
	# Named columns work
	assert list(t.alpha) == [1, 2, 3]
	assert list(t.gamma) == [7, 8, 9]
	
	# Unnamed column accessible as col1_
	assert list(t.col1_) == [4, 5, 6]


def test_table_getattr_starts_with_digit():
	"""Test that column names starting with digits get prefixed with 'c'"""
	t = Table({
		'2023 Revenue': [100, 200, 300],
		'1st Place': [1, 2, 3]
	})
	
	# Sanitized names with 'c' prefix (lowercase)
	assert list(t.c2023_revenue) == [100, 200, 300]
	assert list(t.c1st_place) == [1, 2, 3]


def test_exact_name_cannot_override_a_competing_alias():
    with pytest.warns(UserWarning, match="Duplicate column name 'first_name'"):
        t = Table({"first_name": [1, 2, 3], "first name": [4, 5, 6]})

    with pytest.raises(SerifKeyError, match="ambiguous"):
        _ = t["first_name"]
    with pytest.raises(SerifKeyError, match="ambiguous"):
        _ = t.first_name
    assert list(t.first_name__0) == [1, 2, 3]
    assert list(t["first name"]) == [4, 5, 6]


def test_table_empty_column_name():
	"""Test that empty/special-only column names get system names"""
	t = Table({
		'': [1, 2, 3],
		'   ': [4, 5, 6],  # All spaces
		'$$$': [7, 8, 9]   # All special chars
	})
	
	# Original names work with exact match in __getitem__
	assert list(t['']) == [1, 2, 3]
	assert list(t['   ']) == [4, 5, 6]
	assert list(t['$$$']) == [7, 8, 9]
	
	# All three sanitize to None, so they get system names col0_, col1_, col2_
	assert list(t.col0_) == [1, 2, 3]
	assert list(t.col1_) == [4, 5, 6]
	assert list(t.col2_) == [7, 8, 9]


def test_sanitization_preserves_camelcase():
	"""Test that CamelCase and other valid identifiers work"""
	t = Table({
		'CamelCase': [1, 2, 3],
		'snake_case': [4, 5, 6],
		'UPPERCASE': [7, 8, 9]
	})
	
	assert list(t.camelcase) == [1, 2, 3]  # case-insensitive
	assert list(t.snake_case) == [4, 5, 6]
	assert list(t.uppercase) == [7, 8, 9]  # case-insensitive




