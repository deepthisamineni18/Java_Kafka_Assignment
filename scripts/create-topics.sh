#!/bin/bash
# =============================================================================
# create-topics.sh — Create all Kafka topics required by the pipeline
#
# Topics:
#   source           (12 partitions) — raw telemetry input
#   critical         ( 6 partitions) — readingType A–M
#   nominal          ( 6 partitions) — readingType N–Z
#   regional_archive ( 6 partitions) — all records, 1 partition per region
#
# Partition counts:
#   source: 12 partitions → matches NUM_PRODUCER_THREADS for maximum parallelism.
#           More partitions on source = more parallel log segments on the broker
#           = higher aggregate write throughput.
#
#   critical/nominal: 6 partitions each → balanced for Kafka Streams
#           (NUM_STREAM_THREADS=4 can handle up to 6 partitions with a rebalance
#           that gives 2 threads 2 partitions and 2 threads 1 partition each).
#
#   regional_archive: exactly 6 partitions → one per geographic region,
#           ordered alphabetically:
#             0=Africa, 1=Asia, 2=Australia, 3=Europe,
#             4=North America, 5=South America
#           The RegionPartitioner maps each region to its alphabetical index,
#           so all records for a given region land on the same partition.
#
# --if-not-exists makes this script idempotent (safe to run multiple times).
# =============================================================================

set -euo pipefail

KAFKA_HOME=/opt/kafka
BOOTSTRAP=localhost:9092

# Helper: create a topic with LZ4 compression (matches producer compression)
create_topic() {
    local name=$1
    local partitions=$2
    echo "[Topics] Creating '${name}' (${partitions} partitions, LZ4)"
    ${KAFKA_HOME}/bin/kafka-topics.sh \
        --create \
        --bootstrap-server "${BOOTSTRAP}" \
        --topic            "${name}" \
        --partitions       "${partitions}" \
        --replication-factor 1 \
        --config           compression.type=lz4 \
        --if-not-exists
}

create_topic source            12
create_topic critical           6
create_topic nominal            6
create_topic regional_archive   6

echo ""
echo "[Topics] All topics created:"
${KAFKA_HOME}/bin/kafka-topics.sh \
    --describe \
    --bootstrap-server "${BOOTSTRAP}" \
    --topic source \
    --topic critical \
    --topic nominal \
    --topic regional_archive \
    2>/dev/null | grep "^Topic:" || true

