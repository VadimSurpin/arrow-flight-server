#!/usr/bin/env bash
set -euo pipefail

evidence="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
repo="$(git -C "$evidence" rev-parse --show-toplevel)"
revision=1fc1cd69ac27d1962766b4795840358301e76b09
data="$(cd -- "${1:-$repo/target/stage23/data}" && pwd)"
output="$repo/target/spark-stats-q03/reproduced"

(
    cd "$data"
    sha256sum -c "$evidence/data.sha256"
)

mkdir -p -- "$output"
source="$(mktemp -d -t arrowflight-spark-explain.XXXXXX)"
trap 'rm -rf -- "$source"' EXIT

git -C "$repo" archive "$revision" pom.xml checkstyle.xml spotbugs-exclude.xml \
    flight-client-core flight-server flight-spark flight-starrocks/pom.xml |
    tar -xf - -C "$source"
git -C "$source" apply "$evidence/statistics-toggle.patch"
cp -- "$evidence/q03.sql" "$output/"
cp -- "$evidence/SparkStatsExplainTest.java" \
    "$source/flight-spark/src/test/java/pro/surpin/data/arrowflight/server/"

export SPARK_USER=flight-stats
cd "$source"
mvn -o -B -pl flight-spark -am -Pintegration test \
    -Dtest=SparkStatsExplainTest -Dsurefire.failIfNoSpecifiedTests=false \
    "-Dspark.stats.dataDir=$data" "-Dspark.stats.output=$output" \
    2>&1 | tee "$output/run.log"
