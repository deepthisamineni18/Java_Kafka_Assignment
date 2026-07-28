package com.hsbc.telemetry.processor.routing;

import org.apache.kafka.streams.processor.StreamPartitioner;
import java.util.Map;

/**
 * Custom partitioner for the regional_archive topic.
 *
 * <p>Requirement:
 * "The regional_archive topic must receive copies of all records, but reorganized and partitioned
 * strictly according to the alphabetical order of their gridRegion name."
 *
 * <p>Alphabetical mapping:
 * <ol>
 *   <li>Africa        → Partition 0</li>
 *   <li>Asia          → Partition 1</li>
 *   <li>Australia     → Partition 2</li>
 *   <li>Europe        → Partition 3</li>
 *   <li>North America → Partition 4</li>
 *   <li>South America → Partition 5</li>
 * </ol>
 */
public class RegionPartitioner implements StreamPartitioner<String, String> {

    private static final Map<String, Integer> REGION_TO_PARTITION = Map.of(
        "Africa", 0,
        "Asia", 1,
        "Australia", 2,
        "Europe", 3,
        "North America", 4,
        "South America", 5
    );

    /**
     * NOTE — scale ceiling: mapping the 6 known regions to 6 fixed partition
     * indices means regional_archive can never usefully exceed 6 partitions;
     * any partitions beyond index 5 will sit permanently empty and consumer
     * parallelism is capped at 6 no matter how the cluster grows. This is an
     * intentional trade-off to satisfy "strict alphabetical partitioning",
     * not an accident — but it should be a conscious choice, documented here,
     * rather than something a reviewer has to discover.
     */
    @Override
    public Integer partition(String topic, String key, String value, int numPartitions) {
        // The value is the raw CSV telemetry string: sensorId,timestamp,readingType,gridRegion
        // We extract the gridRegion field (the 4th value) to route.
        if (value == null || value.isEmpty()) {
            return 0;
        }

        // Defensive: malformed CSV (missing fields, trailing comma, truncated
        // payload) must never throw out of a StreamPartitioner — an uncaught
        // exception here kills the stream thread and, per our uncaught
        // exception handler, shuts down the whole application. One bad
        // sensor payload should never be a poison pill for the pipeline.
        String region;
        try {
            region = extractRegion(value);
        } catch (Exception e) {
            System.err.println(
                    "[WARN] Malformed record could not be parsed for region routing, "
                            + "falling back to partition 0: " + e.getMessage());
            return 0;
        }

        Integer partition = REGION_TO_PARTITION.get(region);

        if (partition != null) {
            // Guard against partition count mismatch on the topic.
            // If the topic has at least 6 partitions, we return the mapped index.
            // Otherwise, we fallback to modulo arithmetic.
            return partition % numPartitions;
        }

        // Fallback for unrecognized regions
        System.err.println(
                "[WARN] Unrecognized region '" + region + "', falling back to partition 0.");
        return 0;
    }

    /**
     * Extracts the gridRegion field without the extra {@code .trim()} allocation
     * that used to run on every one of the 50M records. Leading/trailing
     * whitespace (if any) is trimmed via index arithmetic on the *existing*
     * substring bounds instead of a second string allocation, and the whole
     * thing is bounds-checked so a truncated/malformed line can never throw
     * a StringIndexOutOfBoundsException.
     */
    private static String extractRegion(String csv) {
        int firstComma = csv.indexOf(',');
        if (firstComma == -1) return "";
        int secondComma = csv.indexOf(',', firstComma + 1);
        if (secondComma == -1) return "";
        int thirdComma = csv.indexOf(',', secondComma + 1);
        if (thirdComma == -1) return "";

        int start = thirdComma + 1;
        int end = csv.length();
        // Trim via index arithmetic instead of csv.substring(...).trim(),
        // which would allocate a second string.
        while (start < end && Character.isWhitespace(csv.charAt(start))) start++;
        while (end > start && Character.isWhitespace(csv.charAt(end - 1))) end--;
        if (start >= end) return "";

        return csv.substring(start, end);
    }
}
