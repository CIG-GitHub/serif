"""Optional kernels for literal operations on packed UTF-8 strings."""

from ..._execution import DECLINED
from ..storage import BoolStorage, TupleStorage
from . import _USE_RUST, _rs


def literal(storage, method, pattern):
    if not _USE_RUST or storage._mask is not None:
        return DECLINED
    try:
        encoded = pattern.encode('utf-8')
    except UnicodeEncodeError:
        # Python accepts lone surrogates in a search string.
        return DECLINED

    if method == 'split':
        kernel = getattr(_rs, 'string_split', None)
        if kernel is None or not pattern:
            return DECLINED
        rows = kernel(storage._buf, storage._offsets, pattern)
        return DECLINED if rows is None else TupleStorage(rows)

    kernel = getattr(_rs, 'string_boundary', None)
    if kernel is None:
        return DECLINED
    flags = kernel(storage._buf, storage._offsets, encoded, method == 'endswith')
    return DECLINED if flags is None else BoolStorage(bytearray(flags))
