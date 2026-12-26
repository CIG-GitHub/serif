# Numeric vectors

[API reference](README.md) · [Vector reductions](vector.md#reductions)

Integer and float Vectors expose two namespaces. `v.math` includes
elementwise functions and reductions. `v.stats` summarizes observations.
For columns, use the same methods on a numeric column, such as `t.price.stats.median()`.

## Direct attributes

| Receiver | Operations |
|---|---|
| Integer or float | `real` and `imag` return component Vectors. `std()` returns sample standard deviation. |
| Integer | `bit_count()`, `bit_length()` and `to_bytes(length, byteorder, *, signed=False)` apply to each integer. |
| Float | `as_integer_ratio()`, `hex()` and `is_integer()` return ratios, hexadecimal strings and Boolean results respectively. |

## Math reductions

These calls return one number. They skip missing observations.
Ordinary floating-point reductions can vary by backend.
See [floating-point reductions](../invariants.md#15-floating-point-reductions).

| Call | Result |
|---|---|
| `v.math.fsum()` | High-accuracy floating-point sum |
| `v.math.prod()` | Product, with 1 for an empty product |
| `v.math.gcd()`, `v.math.lcm()` | Greatest common divisor or least common multiple of integers |
| `v.math.hypot()` | Euclidean norm |
| `v.math.dist(other)` | Euclidean distance using positions known on both sides |

```python
from serif import Vector

v = Vector([3, None, 4])
assert v.math.hypot() == 5.0
assert list(v.math.pow(2)) == [9.0, None, 16.0]
```

### Choosing a sum

Use `sum()` for exact integer totals and routine floating-point work.
For floating-point data with large cancelling terms, choose
`v.math.fsum()`. It follows Python's `math.fsum` on known values in
input order. This can cost more time, particularly for grouped results.
Converting large integers to floating point can lose precision.

Pass the bound method without parentheses to reuse that choice for a
whole table, individual groups or a window.

```python
from serif import Table

t = Table({"key": [7, 2, 7, 7], "x": [1e16, None, 1.0, -1e16]})
totals = {"total": t.x.math.fsum}

assert t.x.math.fsum() == 1.0
assert list(t.aggregate(totals).total) == [1.0]
assert list(t.aggregate("key", totals).total) == [1.0, 0.0]
assert list(t.window("key", totals).total) == [1.0, 0.0, 1.0, 1.0]
```

The all-missing group contributes the empty sum, `0.0`. Opposite infinities
in one group raise `ValueError`. To sum every numeric column of a numeric
Table independently, use `[col.math.fsum() for col in t.cols()]`.

For reproducible comparisons, keep the input order and Python platform
fixed. Serif preserves Python's `math.fsum` behavior across accelerators.
Python itself documents [occasional differences in the last bit](https://docs.python.org/3/library/math.html#math.fsum)
on some platforms.

## Elementwise math

Call these as `v.math.sqrt()`, `v.math.log(10)` and so on. The receiver
supplies the first argument. Values outside a function's domain can raise.
A missing input gives a missing result. For functions with an additional
numeric operand, use a scalar or a compatible equal-length Vector.
Square brackets mark optional arguments.

| Task | Methods on `v.math` |
|---|---|
| Round or take magnitude | `ceil()`, `floor()`, `trunc()`, `fabs()` |
| Powers and roots | `exp()`, `expm1()`, `pow(exponent)`, `sqrt()`, `isqrt()` |
| Logarithms | `log([base])`, `log10()`, `log1p()`, `log2()` |
| Integer functions | `factorial()`, `comb(k)`, `perm(k=None)` |
| Compare | `isclose(other, *, rel_tol=1e-9, abs_tol=0.0)`, `isfinite()`, `isinf()`, `isnan()` |
| Floating-point parts | `frexp()` and `modf()` return tuple elements. `ldexp(exponent)`, `copysign(sign)`, `nextafter(target)`, `ulp()` |
| Remainders | `fmod(divisor)`, `remainder(divisor)` |
| Angles | `degrees()`, `radians()` |
| Trigonometry | `sin()`, `cos()`, `tan()`, `asin()`, `acos()`, `atan()`, `atan2(x)` |
| Hyperbolic functions | `sinh()`, `cosh()`, `tanh()`, `asinh()`, `acosh()`, `atanh()` |
| Special functions | `erf()`, `erfc()`, `gamma()`, `lgamma()` |

## Statistics

Call these as `v.stats.median()`. Univariate statistics skip missing
observations. Paired statistics require equal lengths and keep only
pairs with both values known. With fewer than two complete pairs,
correlation, covariance and regression return `None`. Invalid statistical
inputs, such as a constant sample for correlation, can still raise.

| Task | Methods on `v.stats` |
|---|---|
| Averages | `mean()`, `fmean()`, `geometric_mean()`, `harmonic_mean(weights=None)` |
| Middle values | `median()`, `median_low()`, `median_high()` |
| Most frequent | `mode()` returns one value. `multimode()` returns a list. |
| Cut points | `quantiles(*, n=4, method="exclusive")` returns cut points. Use `method="inclusive"` to include the endpoints in the population model. |
| Sample spread | `stdev(xbar=None)`, `variance(xbar=None)` accept a precomputed sample mean. |
| Population spread | `pstdev(mu=None)`, `pvariance(mu=None)` accept a population mean. |
| Paired measurements | `correlation(other)`, `covariance(other)`, `linear_regression(other)`. For regression, the receiver is x and the argument is y. |

```python
from serif import Vector

x = Vector([1, 2, None, 4])
y = Vector([3, 5, 99, 9])
assert x.stats.median() == 2
fit = x.stats.linear_regression(y)
assert (fit.slope, fit.intercept) == (2.0, 1.0)
```
