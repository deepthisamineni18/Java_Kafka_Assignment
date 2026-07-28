package com.hsbc.telemetry.processor.model;

/**
 * Representation of a telemetry record inside the Kafka Streams processor.
 * Used for parsing CSV data and performing routing.
 *
 * <p>Implemented as a lightweight record to minimise heap allocation overhead.
 */
public record TelemetryRecord(
        int sensorId, String timestamp, String readingType, String gridRegion) {

    /**
     * Parses a CSV line into a TelemetryRecord.
     *
     * <p>Expected format: sensorId,timestamp,readingType,gridRegion
     * e.g. "10942,2026-07-08T10:15:30Z,VOLTAGE_SPIKE,Asia"
     *
     * @param csvLine The raw CSV line from Kafka.
     * @return A parsed TelemetryRecord, or null if parsing fails.
     */
    public static TelemetryRecord fromCsv(String csvLine) {
        if (csvLine == null || csvLine.isEmpty()) {
            return null;
        }

        try {
            int firstComma = csvLine.indexOf(',');
            if (firstComma == -1) return null;
            int secondComma = csvLine.indexOf(',', firstComma + 1);
            if (secondComma == -1) return null;
            int thirdComma = csvLine.indexOf(',', secondComma + 1);
            if (thirdComma == -1) return null;

            int sensorId = Integer.parseInt(csvLine.substring(0, firstComma));
            String timestamp = csvLine.substring(firstComma + 1, secondComma);
            String readingType = csvLine.substring(secondComma + 1, thirdComma);
            String gridRegion = csvLine.substring(thirdComma + 1);

            return new TelemetryRecord(sensorId, timestamp, readingType, gridRegion);
        } catch (Exception e) {
            // In a production-grade app we would route to a dead-letter queue (DLQ)
            // or log the error. Here we return null to filter out corrupt records.
            return null;
        }
    }
}
