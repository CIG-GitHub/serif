"""Run with PYTHONPATH=src and a release build of serif._rust."""
import random
import statistics
import timeit

from serif import Vector
from serif._vector._numpy import reductions as numpy
from serif._vector._numpy import statistics as numpy_stats
from serif._vector._python import reductions as python
from serif._vector._rust import reductions as rust


def measure(values):
    storage = Vector(values)._storage
    reference = python.fsum(storage)
    # Precompute the divisor to isolate summation in the fsum baseline.
    count = sum(x is not None for x in values)
    for name, fn in [
        ('rust', lambda: rust.reduce_float(storage, mean=False)),
        ('numpy', lambda: numpy.sum_(storage)),
        ('fsum', lambda: python.fsum(storage)),
        ('rust mean', lambda: rust.reduce_float(storage, mean=True)),
        ('numpy mean', lambda: numpy_stats.mean(storage)),
        ('fsum mean', lambda: python.fsum(storage) / count),
    ]:
        error = fn() - (reference / count if name.endswith("mean") else reference)
        number = max(2, 100_000 // len(values))
        seconds = statistics.median(timeit.repeat(fn, number=number, repeat=5))
        print(f'{name:10} {len(values)*number/seconds/1e6:8.1f} M rows/s  error {error:g}')


if __name__ == '__main__':
    rng = random.Random(42)
    for n in (128, 30_000, 1_000_000):
        data = [rng.uniform(-100, 100) for _ in range(n)]
        print(n, 'dense')
        measure(data)
        print(n, '10% null')
        measure([None if rng.random() < .1 else x for x in data])
    for gap in ([], [None]):
        print('cancellation', gap)
        measure(([1e16, 1., -1e16] + gap) * 10_000)
