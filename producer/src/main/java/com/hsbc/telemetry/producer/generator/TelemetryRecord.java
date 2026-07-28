package com.hsbc.telemetry.producer.generator;

/**
 * Immutable value object representing a single IoT power-grid telemetry packet.
 *
 * <h2>CSV Schema</h2>
 * <pre>
 *   sensorId (int32) , timestamp (ISO-8601) , readingType (10-15 chars) , gridRegion
 *   Example:
 *   10942,2026-07-08T10:15:30Z,VOLTAGE_SPIKE,Asia
 *   412,2026-07-08T10:15:31Z,AMP_OVERFLOW,Africa
 * </pre>
 *
 * <h2>Zero-allocation serialisation</h2>
 * <p>{@link #appendCsv(StringBuilder)} writes directly into a caller-provided
 * {@link StringBuilder} that is <em>reused across records</em> within a single
 * virtual thread. This eliminates per-record {@code String} allocation in the
 * hot path and significantly reduces GC pressure at 50 M record throughput.
 *
 * <p>Using a Java {@code record} ensures:
 * <ul>
 *   <li>Immutability — safe to share across threads if needed</li>
 *   <li>Auto-generated {@code equals}, {@code hashCode}, {@code toString}</li>
 *   <li>Compact constructor syntax</li>
 * </ul>
 */
public record TelemetryRecord(
        int sensorId,
        String timestamp,
        String readingType,
        String gridRegion) {

    /**
     * Appends this record as a comma-separated line to {@code sb}.
     *
     * <p>The caller is responsible for resetting {@code sb} (via {@code sb.setLength(0)})
     * before each call to avoid accumulation across records. Typical usage:
     * <pre>
     *   StringBuilder sb = new StringBuilder(80);  // reused per-thread
     *   for (long i = 0; i &lt; count; i++) {
     *       TelemetryRecord r = TelemetryGenerator.generate(i);
     *       sb.setLength(0);
     *       r.appendCsv(sb);
     *       byte[] bytes = sb.toString().getBytes(StandardCharsets.UTF_8);
     *       // ... send to Kafka
     *   }
     * </pre>
     *
     * @param sb the reusable StringBuilder (must not be null)
     */
    public void appendCsv(StringBuilder sb) {
        sb.append(sensorId)
          .append(',')
          .append(timestamp)
          .append(',')
          .append(readingType)
          .append(',')
          .append(gridRegion);
    }

    /**
     * Convenience method that allocates and returns a new CSV {@link String}.
     * Not used in the hot path — only for debugging and verification.
     */
    public String toCsv() {
        StringBuilder sb = new StringBuilder(80);
        appendCsv(sb);
        return sb.toString();
    }
}
