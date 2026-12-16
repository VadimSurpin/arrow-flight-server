#!/usr/bin/env python3
"""Add the latest successful local benchmark to the existing GitHub Pages site."""

import json
import shutil
import sys
from html import escape
from pathlib import Path


def add_report(index, report):
    """Render medians and the exact run link outside the curated data filters."""
    if report["failed"] or not report["rounds"] or index.count("</h1>") != 1:
        raise ValueError("A successful report and a single dashboard heading are required")
    tables = []
    for number, rows in enumerate(report["rounds"], 1):
        order = "baseline first" if number == 1 else "candidate first"
        body = "".join(
            "<tr><td>{query}</td><td>{base_ms:.2f}</td><td>{flight_ms:.2f}</td>"
            "<td>{change_pct:+.2f}%</td><td>{direct_ms:.2f}</td><td>{speedup:.2f}×</td></tr>"
            .format(**row) for row in rows
        )
        tables.append(f"""<div style="overflow-x:auto">
    <table>
      <caption>Round {number}, {order}. Median times in milliseconds.</caption>
      <thead><tr><th>Query</th><th>Base Flight</th><th>Flight</th><th>Change</th>
        <th>Direct Parquet</th><th>Direct / Flight</th></tr></thead>
      <tbody>{body}</tbody>
    </table>
    </div>""")
    section = f"""
  <section id="ci-tpch" class="query-chart">
    <h2>Latest TPC-H performance check</h2>
    <p>{escape(report["timestamp"])} · SF {report["scale_factor"]:g} · Spark local[2] · one Flight server
      · {report["warmups"]} warmups and {report["repetitions"]} measurements per path</p>
    <p>Flight time change from <code>{escape(report["baseline"][:8])}</code>
      to <code>{escape(report["revision"][:8])}</code>.
      A slowdown above {report["threshold_pct"]}% requires confirmation in reverse order.</p>
    {"".join(tables)}
    <p><a href="{escape(report["run_url"], quote=True)}">Actions run and raw samples</a>
      <a href="ci-tpch.json">Download report</a></p>
  </section>
  <h2>Curated measurements</h2>"""
    return index.replace("</h1>", "</h1>" + section, 1)


def main(source, destination):
    """Update the staged site only, leaving the curated files in the repository intact."""
    index = Path(destination) / "index.html"
    report = json.loads(Path(source).read_text(encoding="utf-8"))
    html = add_report(index.read_text(encoding="utf-8"), report)
    index.write_text(html, encoding="utf-8")
    shutil.copyfile(source, index.parent / "ci-tpch.json")


if __name__ == "__main__":
    main(*sys.argv[1:])
