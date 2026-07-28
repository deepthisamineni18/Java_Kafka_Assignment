#!/bin/bash
# =============================================================================
# run-processor.sh — Launch the TelemetryProcessor independently
# =============================================================================

set -euo pipefail

PROCESSOR_JVM_OPTS="${PROCESSOR_JVM_OPTS:- -Xms512m -Xmx512m -XX:+UseG1GC -XX:MaxGCPauseMillis=20 -XX:+ParallelRefProcEnabled -XX:+DisableExplicitGC -XX:SoftRefLRUPolicyMSPerMB=0}"

echo "[Processor] Launching TelemetryProcessor..."
# shellcheck disable=SC2086
exec java ${PROCESSOR_JVM_OPTS} -jar /app/processor.jar
