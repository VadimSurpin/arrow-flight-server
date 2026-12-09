#!/usr/bin/env bash
set -euo pipefail

repo_root="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../.." && pwd)"
compose_files=(-f "${repo_root}/docker/paimon-probe/compose.yml")
project=arrowflight-paimon-probe
up_options=()

if [[ "${1:-}" == "--hdfs" && $# == 1 ]]; then
  compose_files+=(-f "${repo_root}/docker/paimon-probe/compose.hdfs.yml")
  project=arrowflight-paimon-hdfs-probe
  up_options+=(--force-recreate)
elif (( $# != 0 )); then
  echo "Usage: $0 [--hdfs]" >&2
  exit 2
fi

echo "Building flight-server shaded jar..."
(cd "${repo_root}" && ./mvnw -q -pl flight-server -DskipTests package)
server_jar=( "${repo_root}"/flight-server/target/arrow-flight-server-*-shaded.jar )
if [[ ! -f "${server_jar[0]:-}" ]]; then
  echo "Shaded jar not found after build" >&2
  exit 1
fi

cp "${server_jar[0]}" "${repo_root}/docker/paimon-probe/app.jar"
compose=(docker compose -p "${project}" "${compose_files[@]}")
"${compose[@]}" build server
exec "${compose[@]}" up --no-build --pull never "${up_options[@]}" --exit-code-from probe
