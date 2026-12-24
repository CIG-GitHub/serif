"""Compare identical synthetic workloads in isolated Python processes. See README.md."""

import argparse
import hashlib
import importlib.metadata
import json
import os
import platform
import subprocess
import sys
import tempfile
from pathlib import Path
from statistics import median
from time import perf_counter_ns

ROOT = Path(__file__).resolve().parents[1]
TARGETS = ("release", "checkout", "pandas", "polars")
JOINS = ("integer", "text", "composite", "many")
CASES = (
    "from_list",
    "from_dict",
    "add",
    "multiply",
    "chain",
    "filter",
    "compound",
    "missing",
    "prefix",
    "lower",
    "upper",
    "split",
    "sum",
    "group_low",
    "group_high",
    *JOINS,
    "read_csv",
    "read_parquet",
    "write_parquet",
    "report",
)


def numeric(n):
    return {"key": [i % 100 for i in range(n)], "amount": [i % 997 for i in range(n)]}


def fixtures(folder, n):
    import pyarrow as pa
    import pyarrow.parquet as pq
    from pyarrow import csv

    data = pa.table(numeric(n))
    csv.write_csv(data, folder / "in.csv")
    pq.write_table(
        data,
        folder / "in.parquet",
        compression=None,
        use_dictionary=False,
        data_page_version="1.0",
    )


def join_inputs(case, n):
    # Paired keys are unique on the right, but neither component is unique.
    width = n // 10

    def keys(count):
        ids = [i % width for i in range(count)]
        if case == "composite":
            return {"shop": [i // 100 for i in ids], "item": [i % 100 for i in ids]}
        if case == "text":
            return {"key": [f"K{i}" for i in ids]}
        return {"key": ids}

    left = keys(n)
    count = width * (2 if case == "many" else 1)
    right = keys(count)
    return left, {**right, "price": list(range(count))}


def workload(case, n, folder, engine):
    """Prepare inputs once. Return a timed operation and an untimed result decoder."""
    pd = engine.__name__ == "pandas"
    pl = engine.__name__ == "polars"
    frame = engine.DataFrame if pd or pl else engine.Table
    series = engine.Series if pd or pl else engine.Vector

    def columns(t):
        if pd:
            return t.to_dict(orient="list")
        if pl:
            return t.to_dict(as_series=False)
        return t.to_dict()

    def values(v):
        return v.to_list() if pd or pl else list(v)

    def group(t):
        if pd:
            return t.groupby("key", sort=False, as_index=False)["amount"].sum()
        if pl:
            return t.group_by("key").agg(engine.col("amount").sum())
        return t.aggregate("key", {"amount": t.amount.sum})

    def grouped(t):
        data = columns(t)
        return sorted(zip(data["key"], data["amount"], strict=True))

    if case in JOINS:
        left, right = join_inputs(case, n)
        keys = list(left)
        a = frame({**left, "row_id": list(range(n))})
        b = frame(right)

        def join():
            if pd:
                return a.merge(b, on=keys, how="inner")
            if pl:
                return a.join(b, on=keys, how="inner")
            return a.inner_join(b, keys, keys, expect_right_unique=False)

        def joined(t):
            data = columns(t)
            return sorted(
                zip(*(data[k] for k in [*keys, "row_id", "price"]), strict=True)
            )

        return join, joined

    if case in ("prefix", "lower", "upper", "split"):
        v = series([f"Shop{i % 100}-item{i % 997}" for i in range(n)])
        if pl:
            return {
                "prefix": lambda: v.str.starts_with("Shop1-"),
                "lower": lambda: v.str.to_lowercase(),
                "upper": lambda: v.str.to_uppercase(),
                "split": lambda: v.str.split("-"),
            }[case], values
        strings = v.str if pd else v
        return {
            "prefix": lambda: strings.startswith("Shop1-"),
            "lower": strings.lower,
            "upper": strings.upper,
            "split": lambda: strings.split("-"),
        }[case], values

    if case == "missing":
        v = series([None if i % 7 == 0 else i for i in range(n)])
        return (v.isna if pd else v.is_null if pl else v.is_na), values

    data = numeric(n)
    if case == "from_list":
        return lambda: series(data["amount"]), values
    if case == "from_dict":
        return lambda: frame(data), columns
    if case == "group_high":
        data["key"] = [i % (n // 2) for i in range(n)]
    if case in ("group_low", "group_high"):
        t = frame(data)
        return lambda: group(t), grouped
    if case == "read_csv":
        path = str(folder / "in.csv")
        return lambda: engine.read_csv(path), columns
    if case == "write_parquet":
        import pyarrow.parquet as pq

        t = frame(data)
        path = str(folder / "out.parquet")

        def write():
            if pd:
                t.to_parquet(path, compression=None, index=False)
            elif pl:
                t.write_parquet(path, compression="uncompressed")
            else:
                t.to_parquet(path)
            return path

        return write, lambda path: pq.read_table(path).to_pydict()
    if case in ("read_parquet", "report"):
        path = str(folder / "in.parquet")

        def read():
            t = engine.read_parquet(path)
            if case == "report":
                mask = t["amount"] >= 500
                return group(t.filter(mask) if pl else t[mask])
            if not (pd or pl):
                # Force both deferred columns inside the timer.
                for name in data:
                    t[name]
            return t

        return read, grouped if case == "report" else columns

    v = series(data["amount"])
    if case == "sum":
        return v.sum, int
    return {
        "add": lambda: v + 3,
        "multiply": lambda: v * 2,
        "chain": lambda: (v + 3) * 2 - 1,
        "filter": lambda: v[v >= 500] if not pl else v.filter(v >= 500),
        "compound": lambda: (
            v[(v >= 500) & (v < 750)] if not pl else v.filter((v >= 500) & (v < 750))
        ),
    }[case], values


def measure(case, n, folder, engine, repeats):
    run, decode = workload(case, n, folder, engine)

    # Warm up, then compare the complete logical output independently of timing.
    def fingerprint(result):
        normalized = json.dumps(decode(result), sort_keys=True, separators=(",", ":"))
        return hashlib.sha256(normalized.encode()).hexdigest()

    digest = fingerprint(run())
    samples = []
    for i in range(repeats):
        start = perf_counter_ns()
        result = run()
        samples.append((perf_counter_ns() - start) / 1e6)
        if i == repeats - 1 and fingerprint(result) != digest:
            raise ValueError(f"{case} changed between warmup and timed run")
        del result
    center = median(samples)
    return {
        "sha256": digest,
        "samples_ms": samples,
        "median_ms": center,
        "mad_ms": median(abs(x - center) for x in samples),
    }


def worker(target, n, directory, repeats, cases):
    import pyarrow as pa

    pa.set_cpu_count(int(os.environ["POLARS_MAX_THREADS"]))
    if target in ("release", "checkout"):
        import serif._rust

        import serif as engine

        local = Path(engine.__file__).resolve().is_relative_to(ROOT / "src")
        if local != (target == "checkout") or (
            not local and engine.__version__ != "0.4.0"
        ):
            raise RuntimeError(f"Wrong {target} installation: {engine.__file__}")
    else:
        engine = importlib.import_module(target)

    info = {
        "version": engine.__version__,
        "module": engine.__file__,
        "python": platform.python_version(),
        "numpy": importlib.metadata.version("numpy"),
        "pyarrow": pa.__version__,
        "arrow_threads": pa.cpu_count(),
    }
    if target == "polars":
        info["polars_threads"] = engine.thread_pool_size()
    if target in ("checkout", "release"):
        info["rust"] = serif._rust.__file__
    results = {}
    for name in cases:
        results[name] = measure(name, n, Path(directory), engine, repeats)
    print(json.dumps({"info": info, "results": results}))


def hardware():
    info = {
        "platform": platform.platform(),
        "processor": platform.processor() or platform.machine(),
        "logical_cpus": os.cpu_count(),
    }
    cpuinfo = Path("/proc/cpuinfo")
    if cpuinfo.is_file():
        for line in cpuinfo.read_text().splitlines():
            if line.startswith("model name"):
                info["processor"] = line.split(":", 1)[1].strip()
                break
    for name in ("cpu.max", "memory.max"):
        path = Path("/sys/fs/cgroup") / name
        if path.is_file():
            info[name] = path.read_text().strip()
    return info


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--checkout-python", required=True)
    parser.add_argument("--rows", type=int, nargs="+", default=[100_000])
    parser.add_argument("--cases", nargs="+", choices=CASES, default=CASES)
    parser.add_argument("--repeat", type=int, default=5)
    parser.add_argument("--threads", type=int, default=1)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if min(args.rows) < 10_000 or min(args.repeat, args.threads) < 1:
        parser.error("Use at least 10000 rows and positive repeats and threads.")
    env = os.environ.copy()
    for var in (
        "POLARS_MAX_THREADS",
        "OMP_NUM_THREADS",
        "OPENBLAS_NUM_THREADS",
        "RAYON_NUM_THREADS",
    ):
        env[var] = str(args.threads)
    report = {
        "hardware": hardware(),
        "threads": args.threads,
        "revision": subprocess.check_output(
            ["git", "rev-parse", "HEAD"], cwd=ROOT, text=True
        ).strip(),
        "runs": {},
    }
    for n in args.rows:
        runs = report["runs"][n] = {}
        with tempfile.TemporaryDirectory() as folder:
            fixtures(Path(folder), n)
            for target in TARGETS:
                python = (
                    args.checkout_python if target == "checkout" else sys.executable
                )
                command = [
                    python,
                    "-I",
                    __file__,
                    "_worker",
                    target,
                    str(n),
                    folder,
                    str(args.repeat),
                    *args.cases,
                ]
                runs[target] = json.loads(subprocess.check_output(command, env=env))
        print(n, "rows, median ms", *TARGETS)
        for case in args.cases:
            results = [runs[t]["results"][case] for t in TARGETS]
            if len({r["sha256"] for r in results}) != 1:
                raise ValueError(
                    f"{case} outputs disagree at {n} rows: {dict(zip(TARGETS, results))}"
                )
            print(f"{case:16}", *(f"{r['median_ms']:9.3f}" for r in results))
    args.output.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")


if __name__ == "__main__":
    if sys.argv[1:2] == ["_worker"]:
        worker(
            sys.argv[2], int(sys.argv[3]), sys.argv[4], int(sys.argv[5]), sys.argv[6:]
        )
    else:
        main()
