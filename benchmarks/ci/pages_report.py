#!/usr/bin/env python3
"""Publish timing samples and provenance from a successful TPC-H CI run."""

import json
import math
import os
import re
import sys
from html import escape
from pathlib import Path
from statistics import median


def build_report(results, revision, run_url):
    """Return public dashboard data after checking that every query has paired samples."""
    repetitions = results["repetitions"]
    scale_factor = results["scale_factor"]
    if results.get("failed") or type(repetitions) is not int or repetitions < 1:
        raise ValueError("The benchmark failed or has an invalid repetition count")
    if not math.isfinite(scale_factor) or scale_factor <= 0 or not results["queries"]:
        raise ValueError("The benchmark requires a positive scale factor and at least one query")

    queries = []
    for query, pair in results["queries"].items():
        if not re.fullmatch(r"q(?:[1-9]|1\d|2[0-2])", query):
            raise ValueError(f"Unrecognized TPC-H query {query}")
        record = {"query": query.upper()}
        for path in ("flight", "direct"):
            samples = pair[path]["times_ms"]
            if len(samples) != repetitions or any(not math.isfinite(t) or t < 0 for t in samples):
                raise ValueError(f"Invalid timing samples for {query} on {path}")
            record[f"{path}_median_ms"] = median(samples)
        queries.append(record)

    return {
        "revision": revision,
        "run_url": run_url,
        "scale_factor": scale_factor,
        "repetitions": repetitions,
        "queries": queries,
    }


def add_report(index, report):
    """Append the automated run to the curated dashboard."""
    if index.count("</main>") != 1:
        raise ValueError("The dashboard must contain one main section")
    rows = "\n".join(
        f'<tr><td>{item["query"]}</td><td>{item["flight_median_ms"]:g}</td>'
        f'<td>{item["direct_median_ms"]:g}</td></tr>'
        for item in report["queries"]
    )
    section = f"""  <section id="ci-tpch" class="query-chart">
    <h2>Latest automated TPC-H run</h2>
    <p>SF {report["scale_factor"]:g} · {report["repetitions"]} measured repetitions after warmup
      · revision {escape(report["revision"][:8])}</p>
    <table aria-label="Median Spark count times in milliseconds">
      <thead><tr><th>Query</th><th>Flight median (ms)</th><th>Direct HDFS median (ms)</th></tr></thead>
      <tbody>{rows}</tbody>
    </table>
    <p><a href="{escape(report["run_url"], quote=True)}">Open run logs and timing samples</a>
       <a href="ci-tpch.json">Download median timings</a></p>
  </section>
"""
    return index.replace("</main>", section + "</main>", 1)


def main(source, destination):
    """Read an Actions artifact and update the dashboard bundle."""
    results = json.loads(Path(source).read_text(encoding="utf-8"))
    run_url = f'{os.environ["GITHUB_SERVER_URL"]}/{os.environ["GITHUB_REPOSITORY"]}/actions/runs/{os.environ["GITHUB_RUN_ID"]}'
    report = build_report(results, os.environ["GITHUB_SHA"], run_url)
    site = Path(destination)
    index = site / "index.html"
    updated = add_report(index.read_text(encoding="utf-8"), report)
    (site / "ci-tpch.json").write_text(json.dumps(report, indent=2, allow_nan=False) + "\n", encoding="utf-8")
    index.write_text(updated, encoding="utf-8")


if __name__ == "__main__":
    main(*sys.argv[1:])
