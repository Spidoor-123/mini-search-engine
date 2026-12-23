"""Variable-byte integer coding, vectorized with numpy.

Each value is stored in 7-bit groups, lowest first; the high bit means "more bytes follow".
Small gaps between sorted doc ids and positions therefore take one byte instead of four.
"""

import numpy as np

MAX_BYTES = 5  # enough for any uint32


def encode(values: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
    """Return (encoded bytes, size in bytes of each value)."""
    v = np.asarray(values, dtype=np.int64)
    if v.size and (v.min() < 0 or v.max() >= 1 << 32):
        raise ValueError("varbyte values must fit in uint32")
    sizes = np.ones(v.size, dtype=np.int64)
    for i in range(1, MAX_BYTES):
        sizes += v >= 1 << (7 * i)
    starts = np.cumsum(sizes) - sizes
    out = np.zeros(int(sizes.sum()), dtype=np.uint8)
    for i in range(MAX_BYTES):
        has = np.flatnonzero(sizes > i)
        if not has.size:
            break
        more = np.where(sizes[has] > i + 1, 0x80, 0)
        out[starts[has] + i] = ((v[has] >> (7 * i)) & 0x7F) | more
    return out, sizes


def decode(data: np.ndarray) -> np.ndarray:
    ends = np.flatnonzero(data < 0x80)
    if ends.size == data.size:  # every value fits in one byte
        return data.astype(np.int64)
    starts = np.empty_like(ends)
    starts[0] = 0
    starts[1:] = ends[:-1] + 1
    sizes = ends - starts + 1
    out = (data[starts] & 0x7F).astype(np.int64)
    for i in range(1, int(sizes.max())):
        has = np.flatnonzero(sizes > i)
        out[has] |= (data[starts[has] + i] & 0x7F).astype(np.int64) << (7 * i)
    return out
