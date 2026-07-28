#!/bin/bash
# =============================================================================
# run-pipeline.sh — Master pipeline orchestration script
#
# Executes the full IoT Telemetry Aggregation pipeline in 4 sequential phases:
#
#   Phase 1: Start Apache Kafka (KRaft, single-node combined mode)
#   Phase 2: Create Kafka topics (source, critical, nominal, regional_archive)
#   Phase 3: Run TelemetryProducer  → produces TOTAL_RECORDS to 'source'
#   Phase 4: Run TelemetryProcessor → routes records to 3 downstream topics
#
# Timing is recorded at nanosecond resolution via `date +%s%N` and converted
# to seconds using `bc`. A final timing report is printed, then verify.sh runs.
#
# Environment variables (all have defaults):
#   TOTAL_RECORDS          — number of records to produce (default: 50000000)
#   KAFKA_BOOTSTRAP_SERVERS — Kafka address (default: localhost:9092)
#   PRODUCER_JVM_OPTS      — JVM flags for the producer JVM
#   PROCESSOR_JVM_OPTS     — JVM flags for the processor JVM
# =============================================================================

set -euo pipefail

# ── Timing helpers ────────────────────────────────────────────────────────────
now_ns()    { date +%s%N; }
elapsed_s() { echo "scale=3; (${2} - ${1}) / 1000000000" | bc; }

TOTAL_RECORDS="${TOTAL_RECORDS:-50000000}"

echo ""
echo "=================================================================="
echo "  HSBC IoT Telemetry Aggregation & Regional Alert Pipeline"
echo "  Records to produce : ${TOTAL_RECORDS}"
echo "  Kafka bootstrap    : ${KAFKA_BOOTSTRAP_SERVERS:-localhost:9092}"
echo "=================================================================="

PIPELINE_START=$(now_ns)

# ─── Phase 1: Start Kafka ─────────────────────────────────────────────────────
echo ""
echo "[Phase 1/4] Starting Apache Kafka (KRaft mode) ..."
T1_START=$(now_ns)
/scripts/start-kafka.sh
T1_END=$(now_ns)
T1_ELAPSED=$(elapsed_s "${T1_START}" "${T1_END}")
echo "[Phase 1/4] Kafka ready in ${T1_ELAPSED} s"

# ─── Phase 2: Create Topics ───────────────────────────────────────────────────
echo ""
echo "[Phase 2/4] Creating Kafka topics ..."
T2_START=$(now_ns)
/scripts/create-topics.sh
T2_END=$(now_ns)
T2_ELAPSED=$(elapsed_s "${T2_START}" "${T2_END}")
echo "[Phase 2/4] Topics created in ${T2_ELAPSED} s"

# ─── Phase 3: TelemetryProducer ───────────────────────────────────────────────
echo ""
echo "[Phase 3/4] Running TelemetryProducer (${TOTAL_RECORDS} records) ..."
T3_START=$(now_ns)

# shellcheck disable=SC2086  # intentional word-splitting on JVM opts
java ${PRODUCER_JVM_OPTS} -jar /app/producer.jar "${TOTAL_RECORDS}"
PRODUCER_EXIT=$?
T3_END=$(now_ns)
T3_ELAPSED=$(elapsed_s "${T3_START}" "${T3_END}")

if [ "${PRODUCER_EXIT}" -ne 0 ]; then
    echo "[ERROR] Producer exited with code ${PRODUCER_EXIT}. Aborting."
    exit "${PRODUCER_EXIT}"
fi
echo "[Phase 3/4] Producer finished in ${T3_ELAPSED} s"

# ─── Phase 4: TelemetryProcessor ─────────────────────────────────────────────
echo ""
echo "[Phase 4/4] Running TelemetryProcessor (Kafka Streams routing) ..."
T4_START=$(now_ns)

# shellcheck disable=SC2086
java ${PROCESSOR_JVM_OPTS} -jar /app/processor.jar
PROCESSOR_EXIT=$?
T4_END=$(now_ns)
T4_ELAPSED=$(elapsed_s "${T4_START}" "${T4_END}")

if [ "${PROCESSOR_EXIT}" -ne 0 ]; then
    echo "[ERROR] Processor exited with code ${PROCESSOR_EXIT}."
    exit "${PROCESSOR_EXIT}"
fi
echo "[Phase 4/4] Processor finished in ${T4_ELAPSED} s"

# ─── Timing Report ────────────────────────────────────────────────────────────
PIPELINE_END=$(now_ns)
TOTAL_ELAPSED=$(elapsed_s "${PIPELINE_START}" "${PIPELINE_END}")

echo ""
echo "======================================================================"
echo "                       Pipeline Timing Report"
echo "======================================================================"
printf "  Phase 1 — Kafka startup         : %10s s\n" "${T1_ELAPSED}"
printf "  Phase 2 — Topic creation        : %10s s\n" "${T2_ELAPSED}"
printf "  Phase 3 — Producer (%s recs): %10s s\n" "${TOTAL_RECORDS}" "${T3_ELAPSED}"
printf "  Phase 4 — Processor (routing)   : %10s s\n" "${T4_ELAPSED}"
echo "  ────────────────────────────────────────────────────────────────"
printf "  TOTAL wall-clock                : %10s s\n" "${TOTAL_ELAPSED}"
echo "======================================================================"
echo ""

# ─── Correctness Verification ─────────────────────────────────────────────────
echo "[Pipeline] Running post-pipeline correctness verification ..."
/scripts/verify.sh "${TOTAL_RECORDS}"
