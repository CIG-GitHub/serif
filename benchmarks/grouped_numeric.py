"""Compare Table.aggregate with and without native integer-key grouping."""
import statistics
import timeit

from serif import Table
from serif._table._rust import aggregation as rust


def measure(fn):
    fn()
    return statistics.median(timeit.repeat(fn, number=1, repeat=5)) * 1000


if __name__ == '__main__':
    assert rust._USE_RUST and hasattr(rust._rs, 'IntGroups')
    for groups in (100, 10_000):
        n = 100_000
        t = Table({'key': [i % groups for i in range(n)], 'x': [1.25] * n, 'y': [1] * n})
        print(groups, 'groups, milliseconds')
        for name, ops in [
            ('int sum', {'s': t.y.sum}),
            ('int sum + len', {'s': t.y.sum, 'orders': len}),
            ('float sum', {'s': t.x.sum}),
            ('mean', {'m': t.x.mean}),
            ('sum + mean', {'s': t.x.sum, 'm': t.x.mean}),
            ('sum + mean + count', {'s': t.x.sum, 'm': t.x.mean, 'c': t.x.count}),
        ]:
            def run():
                return t.aggregate('key', ops)

            native = measure(run)
            rust._USE_RUST = False
            try:
                previous = measure(run)
            finally:
                rust._USE_RUST = True
            print(f'{name:20} {previous:.3f} -> {native:.3f} ({previous/native:.1f}x)')
        print('whole table', measure(lambda: t.aggregate({'s': t.x.sum})))
