#!/bin/bash
# =============================================================================
# verify.sh — Post-pipeline correctness verification
#
# Validates:
#   1. source topic offset   == TOTAL_RECORDS (all records produced)
#   2. critical + nominal    == TOTAL_RECORDS (every record routed exactly once)
#   3. regional_archive      == TOTAL_RECORDS (full copy of all records)
#   4. Sampled critical records  → readingType first char ∈ [A..M]
#   5. Sampled nominal  records  → readingType first char ∈ [N..Z]
#   6. Each regional_archive partition → correct alphabetical region mapping
#
# Usage:
#   /scripts/verify.sh [EXPECTED_COUNT]
#   EXPECTED_COUNT defaults to 50000000
# =============================================================================

set -euo pipefail

KAFKA_HOME=/opt/kafka
BOOTSTRAP=localhost:9092
EXPECTED="${1:-50000000}"

# ── Count total records in a topic (sum of all partition end-offsets) ─────────
count_records() {
    local topic=$1
    ${KAFKA_HOME}/bin/kafka-get-offsets.sh \
        --bootstrap-server "${BOOTSTRAP}" \
        --topic            "${topic}" \
        --time             -1 \
        2>/dev/null | \
        awk -F: 'NF==3 { sum += $3 } END { print sum + 0 }'
}

echo ""
echo "======================================================================"
echo "                   Correctness Verification Report"
echo "======================================================================"
echo "  Expected record count : ${EXPECTED}"
echo ""

SOURCE_COUNT=$(count_records "source")
CRITICAL_COUNT=$(count_records "critical")
NOMINAL_COUNT=$(count_records "nominal")
ARCHIVE_COUNT=$(count_records "regional_archive")
TOTAL_ROUTED=$((CRITICAL_COUNT + NOMINAL_COUNT))

printf "  source topic              : %14d records\n" "${SOURCE_COUNT}"
printf "  critical topic            : %14d records\n" "${CRITICAL_COUNT}"
printf "  nominal topic             : %14d records\n" "${NOMINAL_COUNT}"
printf "  critical + nominal (sum)  : %14d records\n" "${TOTAL_ROUTED}"
printf "  regional_archive topic    : %14d records\n" "${ARCHIVE_COUNT}"
echo ""

PASS=true

check_count() {
    local label="$1" actual="$2" expected="$3"
    if [ "${actual}" -eq "${expected}" ]; then
        printf "  ✓  %-42s %d\n" "${label}" "${actual}"
    else
        printf "  ✗  %-42s got %d, expected %d\n" "${label}" "${actual}" "${expected}"
        PASS=false
    fi
}

check_count "source == expected"          "${SOURCE_COUNT}"  "${EXPECTED}"
check_count "critical + nominal == expected" "${TOTAL_ROUTED}" "${EXPECTED}"
check_count "regional_archive == expected" "${ARCHIVE_COUNT}" "${EXPECTED}"

echo ""

# ── Sample validation: critical topic (A–M) ───────────────────────────────────
echo "  ── Sampling critical topic (expecting readingType A–M) ──"
CRITICAL_SAMPLE=$(${KAFKA_HOME}/bin/kafka-console-consumer.sh \
    --bootstrap-server "${BOOTSTRAP}" \
    --topic critical \
    --from-beginning \
    --max-messages 30 \
    --timeout-ms 15000 \
    2>/dev/null) || true

CRITICAL_OK=true
while IFS= read -r line; do
    [ -z "${line}" ] && continue
    RT=$(echo "${line}" | cut -d',' -f3)
    FC="${RT:0:1}"
    # Validate first char is in A..M
    if [[ "${FC}" < "A" ]] || [[ "${FC}" > "M" ]]; then
        echo "  ✗  BAD critical record (readingType=${RT}): ${line}"
        CRITICAL_OK=false
        PASS=false
    fi
done <<< "${CRITICAL_SAMPLE}"

if [ "${CRITICAL_OK}" = true ] && [ -n "${CRITICAL_SAMPLE}" ]; then
    COUNT=$(echo "${CRITICAL_SAMPLE}" | grep -c ',' || echo 0)
    printf "  ✓  %d sampled critical records all start with A–M\n" "${COUNT}"
fi

# ── Sample validation: nominal topic (N–Z) ────────────────────────────────────
echo "  ── Sampling nominal topic (expecting readingType N–Z) ──"
NOMINAL_SAMPLE=$(${KAFKA_HOME}/bin/kafka-console-consumer.sh \
    --bootstrap-server "${BOOTSTRAP}" \
    --topic nominal \
    --from-beginning \
    --max-messages 30 \
    --timeout-ms 15000 \
    2>/dev/null) || true

NOMINAL_OK=true
while IFS= read -r line; do
    [ -z "${line}" ] && continue
    RT=$(echo "${line}" | cut -d',' -f3)
    FC="${RT:0:1}"
    if [[ "${FC}" < "N" ]] || [[ "${FC}" > "Z" ]]; then
        echo "  ✗  BAD nominal record (readingType=${RT}): ${line}"
        NOMINAL_OK=false
        PASS=false
    fi
done <<< "${NOMINAL_SAMPLE}"

if [ "${NOMINAL_OK}" = true ] && [ -n "${NOMINAL_SAMPLE}" ]; then
    COUNT=$(echo "${NOMINAL_SAMPLE}" | grep -c ',' || echo 0)
    printf "  ✓  %d sampled nominal records all start with N–Z\n" "${COUNT}"
fi

# ── Regional archive partition mapping ───────────────────────────────────────
echo ""
echo "  ── Regional archive partition → region mapping ──"
declare -A EXPECTED_REGIONS
EXPECTED_REGIONS[0]="Africa"
EXPECTED_REGIONS[1]="Asia"
EXPECTED_REGIONS[2]="Australia"
EXPECTED_REGIONS[3]="Europe"
EXPECTED_REGIONS[4]="North America"
EXPECTED_REGIONS[5]="South America"

for part in 0 1 2 3 4 5; do
    EXP_REGION="${EXPECTED_REGIONS[$part]}"
    SAMPLE_LINE=$(${KAFKA_HOME}/bin/kafka-console-consumer.sh \
        --bootstrap-server "${BOOTSTRAP}" \
        --topic regional_archive \
        --partition "${part}" \
        --from-beginning \
        --max-messages 1 \
        --timeout-ms 8000 \
        2>/dev/null | head -1) || true

    if [ -z "${SAMPLE_LINE}" ]; then
        printf "  ⚠  Partition %d: no records found (expected region: %s)\n" \
            "${part}" "${EXP_REGION}"
        continue
    fi

    ACTUAL_REGION=$(echo "${SAMPLE_LINE}" | cut -d',' -f4)
    if [ "${ACTUAL_REGION}" = "${EXP_REGION}" ]; then
        printf "  ✓  Partition %d → %-16s  (sample: %s)\n" \
            "${part}" "${EXP_REGION}" "${SAMPLE_LINE:0:60}"
    else
        printf "  ✗  Partition %d → expected '%s', got '%s'\n" \
            "${part}" "${EXP_REGION}" "${ACTUAL_REGION}"
        PASS=false
    fi
done

echo ""
echo "======================================================================"
if [ "${PASS}" = true ]; then
    echo "  FINAL RESULT : ALL CHECKS PASSED ✓"
else
    echo "  FINAL RESULT : ONE OR MORE CHECKS FAILED ✗"
    echo "  Check the output above for details."
fi
echo "======================================================================"
echo ""

[ "${PASS}" = true ] && exit 0 || exit 1
