#!/usr/bin/env bash
set -euo pipefail

probe_dir=/paimon-probe
warehouse="${PAIMON_WAREHOUSE:-/data/paimon-warehouse}"
host="${FLIGHT_HOST:-server}"
port="${FLIGHT_PORT:-32010}"
app_jar="${APP_JAR:-/opt/arrowflight/app.jar}"

wait_for_tcp() {
  local target_host="$1"
  local target_port="$2"
  local timeout_seconds="${3:-120}"
  local deadline=$((SECONDS + timeout_seconds))
  while (( SECONDS < deadline )); do
    if bash -c "</dev/tcp/${target_host}/${target_port}" >/dev/null 2>&1; then
      return 0
    fi
    sleep 1
  done
  echo "Timed out waiting for ${target_host}:${target_port}" >&2
  return 1
}

wait_for_tcp "${host}" "${port}" 180

hadoop_cp="$("${HADOOP_HOME}/bin/hadoop" classpath --glob)"
export CLASSPATH="${app_jar}:${HADOOP_CONF_DIR}:${hadoop_cp}${CLASSPATH:+:${CLASSPATH}}"
exec java -DduckDbWarmConnections=0 \
  -cp "${probe_dir}/classes:${CLASSPATH}" \
  PaimonFlightProbe "${warehouse}" "${host}" "${port}"
