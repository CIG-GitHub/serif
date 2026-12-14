class SerifError(Exception):
    """Base exception for serif library."""
    pass


class SerifKeyError(SerifError, KeyError):
    """Raised when a column/key is missing."""
    pass


class SerifTypeError(SerifError, TypeError):
    """Raised for invalid types in API calls."""
    pass


class SerifValueError(SerifError, ValueError):
    """Raised for invalid values or mismatched lengths."""
    pass


class SerifIndexError(SerifError, IndexError):
    """Raised for invalid indexing operations."""
    pass


class SerifEmptyReductionWarning(UserWarning):
    """Warned when all()/any() find no known values.

    all()/any() skip nulls. With no known values -- an empty vector or one
    whose values are all null -- they return the Python identity (all() ->
    True, any() -> False) and warn: the verdict came from no evidence.
    Pass warn_on_empty=False to silence the warning.
    """
    pass
