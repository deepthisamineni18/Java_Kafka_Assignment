#!/bin/bash
# =============================================================================
# run-producer.sh — Launch the TelemetryProducer independently
# =============================================================================

set -euo pipefail

TOTAL_RECORDS="${1:-50000000}"
PRODUCER_JVM_OPTS="${PRODUCER_JVM_OPTS:- -Xms512m -Xmx512m -XX:+UseParallelGC -XX:+DisableExplicitGC}"

echo "[Producer] Launching TelemetryProducer..."
# shellcheck disable=SC2086
exec java ${PRODUCER_JVM_OPTS} -jar /app/producer.jar "${TOTAL_RECORDS}"
