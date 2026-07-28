package com.hsbc.telemetry.processor.topology;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class TelemetryTopologyBuilderTest {

    @Test
    void criticalCsvRecognizesAThroughMReadingType() {
        assertTrue(TelemetryTopologyBuilder.isCriticalCsv(
                "1,2026-07-11T12:00:00Z,AMP_OVERFLOW,Asia"));
        assertTrue(TelemetryTopologyBuilder.isCriticalCsv(
                "2,2026-07-11T12:00:01Z,MOTOR_OVERLOAD,Europe"));
    }

    @Test
    void nominalCsvRecognizesNThroughZReadingType() {
        assertTrue(TelemetryTopologyBuilder.isNominalCsv(
                "3,2026-07-11T12:00:02Z,NOMINAL_LOAD,Africa"));
        assertTrue(TelemetryTopologyBuilder.isNominalCsv(
                "4,2026-07-11T12:00:03Z,ZERO_SEQUENCE,Australia"));
    }

    @Test
    void edgeCasesReturnFalseForMalformedCsv() {
        assertFalse(TelemetryTopologyBuilder.isCriticalCsv(null));
        assertFalse(TelemetryTopologyBuilder.isNominalCsv(""));
        assertFalse(TelemetryTopologyBuilder.isCriticalCsv("no,commas"));
        assertFalse(TelemetryTopologyBuilder.isNominalCsv("1,2026-07-11T12:00:04Z"));
    }

    @Test
    void notCriticalWhenReadingTypeStartsWithN() {
        assertFalse(TelemetryTopologyBuilder.isCriticalCsv(
                "5,2026-07-11T12:00:05Z,NOMINAL_LOAD,Asia"));
    }

    @Test
    void notNominalWhenReadingTypeStartsWithM() {
        assertFalse(TelemetryTopologyBuilder.isNominalCsv(
                "6,2026-07-11T12:00:06Z,MOTOR_OVERLOAD,Europe"));
    }

    @Test
    void trailingCommaWithEmptyReadingTypeDoesNotThrow() {
        // Regression test: a record ending right after the second comma (empty
        // readingType field) used to throw StringIndexOutOfBoundsException from
        // csv.charAt(secondComma + 1), which — left uncaught inside a Kafka
        // Streams branch predicate — would kill the stream thread and, via the
        // SHUTDOWN_APPLICATION uncaught exception handler, take down the whole
        // application. A single malformed sensor payload must never do that.
        String trailingComma = "7,2026-07-11T12:00:07Z,";
        assertFalse(TelemetryTopologyBuilder.isCriticalCsv(trailingComma));
        assertFalse(TelemetryTopologyBuilder.isNominalCsv(trailingComma));
    }
}
