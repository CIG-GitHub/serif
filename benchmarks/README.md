# Side-by-side benchmarks

Run `comparison.py` from the repository root to compare the published
Serif 0.4.0 wheel, an editable checkout, pandas and Polars. The workloads
are synthetic. The original reporting script uses different data and
operations, so its timings belong in a separate series.

## Set up once

Use Python 3.12 and a stable Rust toolchain with Cargo. These commands
create two separate virtual environments on Linux or macOS. The comparison
packages are optional and stay outside the library's runtime and test dependencies.

```bash
python3.12 -m venv .venv-reference
python3.12 -m venv .venv-candidate
.venv-reference/bin/python -m pip install --only-binary=:all: \
    serif==0.4.0 pandas==3.1.2 polars==2.2.0 numpy==2.5.5 pyarrow==27.0.0
SERIF_RUST=required .venv-candidate/bin/python -m pip install -e . \
    numpy==2.5.5 pyarrow==27.0.0
```

Repeat the editable install after changing Rust code. The runner requires
both native extensions to load and checks the paths to distinguish the
two installations even when their version numbers match.

## Run

```bash
.venv-reference/bin/python -I benchmarks/comparison.py \
    --checkout-python .venv-candidate/bin/python \
    --rows 10000 100000 --output /tmp/serif-results.json

.venv-reference/bin/python -I benchmarks/comparison.py \
    --checkout-python .venv-candidate/bin/python \
    --rows 1000000 --cases integer composite prefix report \
    --repeat 3 --threads 1 --output /tmp/serif-large.json
```

Use `--help` for the case names. The default is 100,000 rows, five measured
runs and one thread for configurable compute pools. Thread settings do
not enforce process affinity or limit all I/O threads. Workers run
sequentially in fresh processes per engine and size. Use a quiet machine,
compare repeated runs and check the JSON for versions, paths, CPU limits,
Git revision, raw milliseconds, median and median absolute deviation (MAD).
The revision describes HEAD, so record any uncommitted changes separately.

## What the clock includes

- Inputs are deterministic. Only `from_list` and `from_dict` time construction
  from Python containers. Arithmetic and filtering start with native columns.
  The missingness test sets every seventh value to null. String operations
  use mixed-case ASCII labels with one separator.
- Grouped sums use 100 groups or one group per two rows. Inner joins use a
  right key space one tenth the size of the left input. Integer, text and
  composite cases have identical matches. Composite keys split the integer
  into quotient and remainder modulo 100. The many-to-many case repeats
  each right key twice. All four cases disable uniqueness checks.
- Every reader gets the same two integer columns from PyArrow-generated
  files. CSV reads include inference. Serif has no public CSV writer.
  Parquet reads force access to both columns. Parquet writes use uncompressed
  output with each engine's own encoding defaults. Validation reads the
  output with PyArrow outside the timer. File timings use warm caches.
- `report` reads Parquet, keeps amounts of at least 500 and sums by key.
  Each engine can use its normal filtering and grouping implementation.

The warmup and final timed result must agree. Outside the timer, the runner
converts outputs to Python values and compares their SHA-256 fingerprints
across all four engines. It sorts grouped and joined rows to ignore row
order while retaining duplicates. The check covers values, not physical
dtypes or output ordering for those operations. It fails on disagreement
before reporting that case. No wall-clock threshold affects pytest or CI.
