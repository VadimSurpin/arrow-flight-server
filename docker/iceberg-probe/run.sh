#!/usr/bin/env bash
set -euo pipefail

repo_root="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../.." && pwd)"
compose_files=(-f "${repo_root}/docker/iceberg-probe/compose.yml")
runtime_image=arrowflight-iceberg-runtime:local
build_context="${repo_root}"
dockerfile="${repo_root}/docker/Dockerfile"

if [[ "${1:-}" == "--flight" && $# == 1 ]]; then
  run_id="$(cat /proc/sys/kernel/random/uuid)"
  compose_files+=(-f "${repo_root}/docker/iceberg-probe/compose.flight.yml" -p "arrowflight-iceberg-flight-${run_id%%-*}")
elif [[ "${1:-}" == "--spark-only" && $# == 1 ]]; then
  compose_files+=(-f "${repo_root}/docker/iceberg-probe/compose.spark.yml")
  runtime_image=arrowflight-iceberg-spark:local
  build_context="${repo_root}/docker"
  dockerfile="${repo_root}/docker/iceberg-probe/Dockerfile.spark"
elif (( $# != 0 )); then
  echo "Usage: $0 [--flight|--spark-only]" >&2
  exit 2
fi

if [[ -z "${FLIGHT_RUNTIME_IMAGE:-}" ]]; then
  export FLIGHT_RUNTIME_IMAGE="${runtime_image}"
  docker build -f "${dockerfile}" \
    --build-arg "UBUNTU_MIRROR=${UBUNTU_MIRROR:-https://archive.ubuntu.com/ubuntu}" \
    -t "${FLIGHT_RUNTIME_IMAGE}" "${build_context}"
fi

compose=(docker compose "${compose_files[@]}")
if [[ "${1:-}" != "--flight" ]]; then
  exec "${compose[@]}" up --build --exit-code-from probe
fi

export ICEBERG_PROBE_ROOT="hdfs://hdfs-namenode:8020/iceberg-flight-probe/${run_id}"
export FLIGHT_ICEBERG_WAREHOUSE="${ICEBERG_PROBE_ROOT}/warehouse"
cleanup() {
  local status=$?
  if (( status != 0 )); then
    "${compose[@]}" logs --tail 80 flight >&2 || true
  fi
  "${compose[@]}" down
  return "${status}"
}
trap cleanup EXIT
"${compose[@]}" build probe
"${compose[@]}" up -d --wait hdfs-datanode
"${compose[@]}" run --rm --no-deps -e ICEBERG_PROBE_ROOT probe bash /iceberg-probe/probe.sh --spark-only

flight_probe() {
  "${compose[@]}" run --rm --no-deps probe bash -ec '
    hadoop_cp="$("${HADOOP_HOME}/bin/hadoop" classpath --glob)"
    exec java --add-opens=java.base/java.nio=ALL-UNNAMED \
      -cp "/iceberg-probe/classes:${APP_JAR}:${HADOOP_CONF_DIR}:${hadoop_cp}" IcebergFlightProbe flight "$@"
  ' -- "$@"
}

"${compose[@]}" up -d --wait flight
flight_probe "${FLIGHT_ICEBERG_WAREHOUSE}"
export FLIGHT_ICEBERG_WAREHOUSE=
"${compose[@]}" up -d --wait flight
flight_probe
