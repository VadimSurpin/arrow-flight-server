# TPC-H performance check

[Benchmark Pages](../../.github/workflows/benchmark-pages.yml) runs the `perf` job for each PR to `main`, every push to `main` and manual dispatches. Only successful runs on `main` can deploy. PRs render the site without deployment permissions. [Load Test](../../.github/workflows/load-test.yml) remains a separate manual HDFS experiment.

## Measurements

The job generates one TPC-H SF 0.1 dataset and uses the same local Parquet files, SQL and test harness for both revisions on one GitHub-hosted Ubuntu runner. A PR compares its synthetic merge commit with the PR base. A push compares the new tip with the previous tip. A manual run compares the selected commit with its first parent.

Spark runs in local[2] mode with one embedded Flight server. Q1, Q6 and Q14 use the SQL in [the TPC-H suite](../suites/tpch/queries). Each query has two warmups and seven timed repetitions per path. Timings include planning and result collection. Every Flight result must equal the direct Parquet result. Direct timings provide context for the speedup column.

For each query, a Flight median above 1.20 times the baseline Flight median triggers a second round in reverse revision order. A query exceeding the threshold in both rounds fails `perf`. Exactly 20% passes. A failure leaves the live dashboard unchanged. The check measures local performance and cannot establish distributed HDFS throughput. Review variation on successive unchanged builds before treating 20% as a calibrated limit.

The job summary shows both revisions and all measured rounds. The `tpch-perf` artifact contains raw times, the JSON report and available Surefire diagnostics. The dashboard retains curated data and links to the Actions run. Its `ci-tpch.json` contains medians, both SHAs and the run URL.

## Repository setup

1. In **Settings → Pages → Build and deployment**, select **GitHub Actions**. Allow deployments from `main` in the `github-pages` environment. Automatic publication needs a deployment policy that permits unattended runs from that branch.
2. After `perf` has run on a PR, add the GitHub Actions check **perf** to the required status checks in the ruleset or branch protection for `main`. Leave `deploy` optional since it only runs on `main`.
3. Merge the workflow into the default branch. For evidence, open a successful **Benchmark Pages** run triggered by a push to `main`. The deployment summary links to the public site after checking its JSON revision and run URL and the HTML link. A commit to `gh-pages` alone does not demonstrate a live deployment.

The benchmark copies the candidate test harness into a disposable baseline checkout in Actions. The existing curated page generator and tracked `pages/` files are left untouched. Run the Python rule and rendering tests with `python3 -m unittest discover -s benchmarks/ci`.
