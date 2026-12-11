# TPC-H in GitHub Actions

[Load Test](../../.github/workflows/load-test.yml) runs Q1, Q6 and Q14 at SF 0.01 whenever `main` is updated and weekly on Monday at 02:17 UTC. It measures two repetitions after one warmup against Spark with Arrow Flight and Spark reading Parquet directly from HDFS. The reported times cover Spark's `count()` action. A query error or a difference in the two row counts fails the job. The Actions summary and artifact contain the measurements and any failures.

Run **Load Test** manually from the Actions tab with `queries=all` for the full suite. The manual inputs also control scale factor and repetition count. The dashboard uses successful automatic runs, with a link back to the Actions run for samples and logs.

Set **Settings → Pages → Build and deployment → Source** to **GitHub Actions**. The deployment uses the `github-pages` environment and publishes the curated dashboard with a separate section for the latest automatic run. The bundle preserves legacy reports from the `gh-pages` branch. [GitHub Pages configuration](https://docs.github.com/en/pages/getting-started-with-github-pages/configuring-a-publishing-source-for-your-github-pages-site).
