"""Low-level contracts shared by optional physical backends.

Backends advance only on DECLINED. A result of None is a successful
response, and backend exceptions propagate to the caller.
"""


DECLINED = object()


def _load_numpy():
    """Return NumPy when installed, otherwise None."""
    try:
        import numpy
    except ImportError:
        return None
    return numpy


def _load_rust():
    """Return Serif's compiled Rust kernels when built, otherwise None."""
    try:
        from . import _rust
    except ImportError:
        return None
    return _rust


def _load_arrow():
    """Return (pyarrow, pyarrow.compute) when installed, otherwise Nones."""
    try:
        import pyarrow
        import pyarrow.compute
    except ImportError:
        return None, None
    return pyarrow, pyarrow.compute
