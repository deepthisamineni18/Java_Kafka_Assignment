package com.hsbc.telemetry.producer.generator;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

class TelemetryRecordTest {

    @Test
    void appendCsvWritesCommaSeparatedFields() {
        TelemetryRecord record = new TelemetryRecord(
                123, "2026-07-11T12:00:00Z", "VOLTAGE_SPIKE", "Asia");
        StringBuilder sb = new StringBuilder();

        record.appendCsv(sb);

        assertEquals("123,2026-07-11T12:00:00Z,VOLTAGE_SPIKE,Asia", sb.toString());
    }

    @Test
    void toCsvReturnsExpectedCsvLine() {
        TelemetryRecord record = new TelemetryRecord(
                456, "2026-01-01T00:00:01Z", "AMP_OVERFLOW", "Europe");

        assertEquals("456,2026-01-01T00:00:01Z,AMP_OVERFLOW,Europe", record.toCsv());
    }
}
