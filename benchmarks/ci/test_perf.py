"""Regression tests for the CI decision and dashboard."""

import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import pages_report
import perf


def sample(**times):
    """Build one valid run with optional per-query Flight medians."""
    return dict(scale_factor=0.1, repetitions=7, warmups=2, queries={
        q: dict(flight=[times.get(q, 100)] * 7, direct=[200] * 7) for q in perf.QUERIES
    })


class PerformanceTest(unittest.TestCase):
    def test_both_revisions_use_candidate_maven_settings(self):
        settings = perf.ROOT / ".github/maven-settings.xml"
        self.assertTrue(settings.is_file())
        with tempfile.TemporaryDirectory() as temp:
            output = Path(temp) / "samples.json"
            for source in (perf.ROOT / "baseline", perf.ROOT):
                with patch.object(perf.subprocess, "run") as run:
                    run.side_effect = lambda *args, **kwargs: output.write_text("{}", encoding="utf-8")
                    perf.measure(source, output, {})
                    command = run.call_args.args[0]
                    self.assertEqual(str(settings), command[command.index("--settings") + 1])
                    self.assertEqual(source, run.call_args.kwargs["cwd"])
                output.unlink()

    def test_limit_is_strict_and_outliers_do_not_change_median(self):
        new = sample(q01=120, q06=120.01, q14=80)
        new["queries"]["q01"]["flight"][-1] = 900
        rows = perf.compare(sample(), new)
        self.assertEqual({"Q06"}, perf.regressions(rows))
        self.assertEqual(120, rows[0]["flight_ms"])
        self.assertEqual(2.5, rows[2]["speedup"])

    def test_incomplete_or_incomparable_run_fails(self):
        for bad in (dict(scale_factor=1), dict(warmups=1), dict(failed=["q01"]), dict(queries={})):
            with self.assertRaises(ValueError):
                perf.compare(sample(), {**sample(), **bad})
        for samples in ([1] * 6, [float("nan")] * 7, [0] * 7):
            new = sample()
            new["queries"]["q14"]["direct"] = samples
            with self.assertRaises(ValueError):
                perf.compare(sample(), new)

    def simulate(self, *runs):
        """Use synthetic measurements without starting Spark or writing to the checkout."""
        with (patch.dict(os.environ, GITHUB_SERVER_URL="https://github.com",
                         GITHUB_REPOSITORY="owner/repo", GITHUB_RUN_ID="123",
                         GITHUB_SHA="abcdef1234", BASE_SHA="1234567890"),
              patch.object(perf.shutil, "copyfile"),
              patch.object(perf.subprocess, "run"),
              patch.object(perf, "measure", side_effect=runs) as measure):
            report = perf.benchmark(Path("dataset"), Path("results"))
            return report, [call.args[0] for call in measure.call_args_list]

    def test_only_repeated_regressions_block_publication(self):
        report, sources = self.simulate(sample(), sample(q01=125, q06=150),
                                        sample(q06=130, q14=130), sample())
        base = perf.ROOT / "baseline"
        self.assertEqual([base, perf.ROOT, perf.ROOT, base], sources)
        self.assertEqual(["Q06"], report["failed"])
        with self.assertRaises(ValueError):
            pages_report.add_report("<h1>Title</h1>", report)

    def test_unconfirmed_slowdown_keeps_both_rounds(self):
        report, _ = self.simulate(sample(), sample(q01=135), sample(), sample())
        self.assertEqual([], report["failed"])
        self.assertIn("Round 2", pages_report.add_report("<h1>Title</h1>", report))

    def test_success_updates_existing_dashboard_and_links_to_run(self):
        report, sources = self.simulate(sample(), sample())
        self.assertEqual(2, len(sources))
        with tempfile.TemporaryDirectory() as temp:
            site = Path(temp)
            source = site / "source.json"
            source.write_text(json.dumps(report), encoding="utf-8")
            index = site / "index.html"
            original = (perf.ROOT / "pages/index.html").read_text(encoding="utf-8")
            index.write_text(original, encoding="utf-8")
            pages_report.main(source, site)
            html = index.read_text(encoding="utf-8")
            self.assertEqual(1, html.count('id="ci-tpch"'))
            self.assertIn('href="https://github.com/owner/repo/actions/runs/123"', html)
            self.assertIn("abcdef12", html)
            self.assertIn("exploratory.html", html)
            self.assertEqual(source.read_bytes(), (site / "ci-tpch.json").read_bytes())
