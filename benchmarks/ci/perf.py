#!/usr/bin/env python3
"""Compare two revisions on one runner, then check per-query regressions."""

import json
import math
import os
import shutil
import subprocess
import sys
import tempfile
from datetime import datetime, timezone
from pathlib import Path
from statistics import median

ROOT = Path(__file__).resolve().parents[2]
HARNESS = Path("flight-spark/src/test/java/pro/surpin/data/arrowflight/server/SparkTpchPerfTest.java")
QUERIES = ("q01", "q06", "q14")
LIMIT = 20
SCALE_FACTOR = 0.1


def compare(base, candidate):
    """Compare Flight medians only after checking both sets of samples."""
    for run in (base, candidate):
        if (run.get("failed") or set(run["queries"]) != set(QUERIES)
                or run["scale_factor"] != SCALE_FACTOR or run["warmups"] != 2 or run["repetitions"] != 7):
            raise ValueError("Incomplete or incompatible TPC-H run")
    rows = []
    for query in QUERIES:
        for run in (base, candidate):
            for mode in ("flight", "direct"):
                samples = run["queries"][query][mode]
                if len(samples) != run["repetitions"] or any(
                        not math.isfinite(t) or t <= 0 for t in samples):
                    raise ValueError(f"Invalid timings for {query} / {mode}")
        old = median(base["queries"][query]["flight"])
        new = median(candidate["queries"][query]["flight"])
        direct = median(candidate["queries"][query]["direct"])
        # Compare integer nanoseconds so exactly +20% passes despite float rounding.
        rows.append(dict(query=query.upper(), base_ms=old, flight_ms=new, direct_ms=direct,
                         change_pct=100 * (new - old) / old, speedup=direct / new,
                         over_limit=round(new * 1_000_000) * 100 > round(old * 1_000_000) * (100 + LIMIT)))
    return rows


def regressions(rows):
    """Return queries exceeding the time budget in one round."""
    return {row["query"] for row in rows if row["over_limit"]}


def measure(source, output, env):
    """Run the same test source in each checkout and require fresh output."""
    if output.exists():
        raise FileExistsError(output)
    # The baseline checkout can predate the CI settings file.
    subprocess.run(["mvn", "--settings", str(ROOT / ".github/maven-settings.xml"),
                    "-B", "-ntp", "-Pperf", "-pl", "flight-spark", "-am", "test",
                    "-Dtest=SparkTpchPerfTest", "-Dsurefire.failIfNoSpecifiedTests=false",
                    "-Djacoco.skip=true"], cwd=source, check=True,
                   env={**env, "PERF_OUTPUT": str(output)})
    return json.loads(output.read_text(encoding="utf-8"))


def benchmark(directory, results):
    """Generate Parquet once and reverse revision order to confirm slow queries."""
    base = ROOT / "baseline"
    shutil.copyfile(ROOT / HARNESS, base / HARNESS)
    env = dict(os.environ, PERF_DATA=str(directory), SPARK_LOCAL_IP="127.0.0.1",
               PERF_QUERIES=str(ROOT / "benchmarks/suites/tpch/queries"),
               BENCHMARK_SCALE_FACTOR=str(SCALE_FACTOR), BENCHMARK_DATASET="tpch", BENCHMARK_SCHEMA="tpch",
               FLIGHT_HOSTS="localhost", FLIGHT_SERVER_DATA_DIRS=str(directory))
    subprocess.run([sys.executable, ROOT / "benchmarks/benchbase-spark/generate-duckdb-data.py"],
                   env=env, check=True)
    reference = measure(base, results / "base.json", env)
    candidate = measure(ROOT, results / "candidate.json", env)
    first = compare(reference, candidate)
    rounds = [first]
    failed = regressions(first)
    if failed:
        print(f"Repeating in reverse order for {sorted(failed)}", flush=True)
        retry = measure(ROOT, results / "candidate-retry.json", env)
        retry_base = measure(base, results / "base-retry.json", env)
        rounds.append(compare(retry_base, retry))
        failed &= regressions(rounds[-1])
    run_url = f'{env["GITHUB_SERVER_URL"]}/{env["GITHUB_REPOSITORY"]}/actions/runs/{env["GITHUB_RUN_ID"]}'
    return dict(revision=env["GITHUB_SHA"], baseline=env["BASE_SHA"], run_url=run_url,
                timestamp=datetime.now(timezone.utc).isoformat(timespec="seconds"),
                scale_factor=candidate["scale_factor"], warmups=candidate["warmups"],
                repetitions=candidate["repetitions"], threshold_pct=LIMIT,
                rounds=rounds, failed=sorted(failed))


def summary(report):
    """Write all rounds to the Actions summary, including confirmed failures."""
    with open(os.environ["GITHUB_STEP_SUMMARY"], "a", encoding="utf-8") as out:
        print(f"## TPC-H SF {SCALE_FACTOR:g} · Spark local[2] · Flight vs local Parquet", file=out)
        print(f'Base `{report["baseline"][:8]}` → candidate `{report["revision"][:8]}`', file=out)
        print(f"\nTwo warmups and seven measurements per path. Limit +{LIMIT}% per query.", file=out)
        for i, rows in enumerate(report["rounds"], 1):
            print(f"\n### Round {i}\n", file=out)
            print("| Query | Base Flight (ms) | Flight (ms) | Change | Direct (ms) |", file=out)
            print("|---|---:|---:|---:|---:|", file=out)
            for row in rows:
                print("| {query} | {base_ms:.2f} | {flight_ms:.2f} | {change_pct:+.2f}% | "
                      "{direct_ms:.2f} |".format(**row), file=out)
        if report["failed"]:
            print("\n**Confirmed regression** in " + ", ".join(report["failed"]), file=out)
        elif len(report["rounds"]) > 1:
            print("\nThe second round did not confirm the initial slowdown.", file=out)


def main():
    """Keep JSON available on failure and fail the job for a confirmed regression."""
    results = ROOT / "benchmarks/ci/results"
    results.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory() as directory:
        report = benchmark(Path(directory), results)
    (results / "ci-tpch.json").write_text(json.dumps(report, indent=2, allow_nan=False) + "\n",
                                          encoding="utf-8")
    summary(report)
    for query in report["failed"]:
        print(f"::error::{query} exceeded +{LIMIT}% in both rounds")
    return int(bool(report["failed"]))


if __name__ == "__main__":
    raise SystemExit(main())
