#!/bin/bash
# =============================================================================
# start-kafka.sh — Start Apache Kafka in KRaft mode
#
# Steps:
#   1. Generate a unique Cluster ID via kafka-storage.sh
#   2. Format the KRaft log directory (idempotent via --ignore-formatted)
#   3. Start kafka-server-start.sh in the background
#   4. Poll until the broker accepts TCP connections (max 120 s)
# =============================================================================

set -euo pipefail

KAFKA_HOME=/opt/kafka
CONFIG=/etc/kafka/server.properties
LOG_DIR=/tmp/kafka-logs

echo "[Kafka] ── KRaft Storage Format ──────────────────────────────────────"

# Generate a fresh cluster-id each run (stored in the KRaft metadata log)
CLUSTER_ID=$(${KAFKA_HOME}/bin/kafka-storage.sh random-uuid)
echo "[Kafka] Cluster ID: ${CLUSTER_ID}"

# Format the log directory. --ignore-formatted makes this a no-op if the
# directory was already formatted (useful for restarts inside the same container)
${KAFKA_HOME}/bin/kafka-storage.sh format \
    --config      "${CONFIG}" \
    --cluster-id  "${CLUSTER_ID}" \
    --ignore-formatted \
    2>&1 | grep -v "^$" || true

echo "[Kafka] ── Starting Broker ──────────────────────────────────────────"

# Suppress Kafka's verbose log4j output; only warnings and errors will appear.
# KAFKA_HEAP_OPTS is inherited from the Docker ENV (700 MB heap + G1GC).
export LOG_DIR=/tmp/kafka-server-logs
mkdir -p "${LOG_DIR}"

${KAFKA_HOME}/bin/kafka-server-start.sh "${CONFIG}" \
    > /tmp/kafka-server.log 2>&1 &

KAFKA_PID=$!
echo "[Kafka] PID: ${KAFKA_PID}"
echo "${KAFKA_PID}" > /tmp/kafka.pid

# ── Readiness probe ───────────────────────────────────────────────────────────
# Poll tcp:9092 with netcat first (fast), then verify topic listing works.
echo "[Kafka] Waiting for broker to accept connections..."

MAX_WAIT=120
ELAPSED=0

while true; do
    if nc -z localhost 9092 2>/dev/null; then
        # Port is open — now verify the broker is fully initialised
        if ${KAFKA_HOME}/bin/kafka-topics.sh \
                --bootstrap-server localhost:9092 \
                --list > /dev/null 2>&1; then
            break
        fi
    fi

    if [ "${ELAPSED}" -ge "${MAX_WAIT}" ]; then
        echo "[Kafka] ERROR: Broker did not become ready within ${MAX_WAIT}s."
        echo "[Kafka] Last 20 lines of server log:"
        tail -20 /tmp/kafka-server.log || true
        exit 1
    fi

    sleep 2
    ELAPSED=$((ELAPSED + 2))
    echo "[Kafka] ... still waiting (${ELAPSED}s elapsed)"
done

echo "[Kafka] Broker is ready after ${ELAPSED}s."
