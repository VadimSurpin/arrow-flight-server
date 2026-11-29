#!/usr/bin/env bash
set -euo pipefail

repo_root="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../.." && pwd)"
compose_file="${repo_root}/docker/paimon-probe/compose.yml"
runtime_image=arrowflight-paimon-runtime:local
build_context="${repo_root}"
dockerfile="${repo_root}/docker/Dockerfile"

if (( $# != 0 )); then
  echo "Usage: $0" >&2
  exit 2
fi

if [[ -z "${FLIGHT_RUNTIME_IMAGE:-}" ]]; then
  export FLIGHT_RUNTIME_IMAGE="${runtime_image}"
  docker build -f "${dockerfile}" \
    --build-arg "UBUNTU_MIRROR=${UBUNTU_MIRROR:-https://archive.ubuntu.com/ubuntu}" \
    -t "${FLIGHT_RUNTIME_IMAGE}" "${build_context}"
fi

exec docker compose -f "${compose_file}" up --build --exit-code-from probe
