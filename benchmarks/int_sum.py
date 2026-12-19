"""Compare exact integer sum backends with PYTHONPATH=src and release Rust."""
import random
import statistics
import timeit

from serif import Vector
from serif._execution import DECLINED
from serif._vector._numpy import reductions as numpy
from serif._vector._python import reductions as python
from serif._vector._rust import reductions as rust


def measure(values):
    storage = Vector(values)._storage
    expected = sum(x for x in values if x is not None)

    def previous():
        result = numpy.sum_(storage)
        return python.sum_(storage, int) if result is DECLINED else result

    def native():
        return rust.sum_int(storage)

    for name, fn in [('Rust', native), ('NumPy + fallback', previous)]:
        assert fn() == expected
        reps = max(1, 100_000 // len(values))
        elapsed = statistics.median(timeit.repeat(fn, number=reps, repeat=7))
        print(f'{name:18} {len(values)*reps/elapsed/1e6:9.1f} M rows/s')


if __name__ == '__main__':
    rng = random.Random(42)
    for n in (128, 30_000, 1_000_000):
        data = [rng.randrange(-1000, 1000) for _ in range(n)]
        print(n, 'dense')
        measure(data)
        print(n, '10% null')
        measure([None if rng.random() < .1 else x for x in data])
    print('full int64 range')
    measure([-(1 << 63), (1 << 63) - 1] * 500_000)
