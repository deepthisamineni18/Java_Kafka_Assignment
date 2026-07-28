package com.hsbc.telemetry.producer.generator;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;

class TelemetryGeneratorTest {

    @Test
    void generateCyclesTimestampPoolBySequenceNumber() {
        TelemetryRecord first = TelemetryGenerator.generate(0);
        TelemetryRecord wrapped = TelemetryGenerator.generate(86_400);

        assertEquals("2026-01-01T00:00:00Z", first.timestamp());
        assertEquals(first.timestamp(), wrapped.timestamp());
    }

    @Test
    void generateProducesWellFormedCsv() {
        TelemetryRecord record = TelemetryGenerator.generate(1);
        String csv = record.toCsv();

        assertNotNull(csv);
        assertFalse(csv.isEmpty());
        assertEquals(4, csv.split(",", -1).length);
        assertEquals(record.gridRegion(), csv.substring(csv.lastIndexOf(',') + 1));
    }
}
