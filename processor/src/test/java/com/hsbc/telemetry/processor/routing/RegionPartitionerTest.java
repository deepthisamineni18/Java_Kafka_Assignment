package com.hsbc.telemetry.processor.routing;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

class RegionPartitionerTest {

    private final RegionPartitioner partitioner = new RegionPartitioner();

    @Test
    void africaRoutesToPartitionZero() {
        String csv = "412,2026-01-01T00:00:00Z,AMP_OVERFLOW,Africa";
        assertEquals(0, partitioner.partition("regional_archive", "key", csv, 6));
    }

    @Test
    void asiaRoutesToPartitionOne() {
        String csv = "10942,2026-01-01T00:00:00Z,VOLTAGE_SPIKE,Asia";
        assertEquals(1, partitioner.partition("regional_archive", "key", csv, 6));
    }

    @Test
    void australiaRoutesToPartitionTwo() {
        String csv = "555,2026-01-01T00:00:00Z,ZERO_SEQUENCE,Australia";
        assertEquals(2, partitioner.partition("regional_archive", "key", csv, 6));
    }

    @Test
    void europeRoutesToPartitionThree() {
        String csv = "1234,2026-01-01T00:00:00Z,PHASE_BALANCE,Europe";
        assertEquals(3, partitioner.partition("regional_archive", "key", csv, 6));
    }

    @Test
    void northAmericaRoutesToPartitionFour() {
        String csv = "9876,2026-01-01T00:00:00Z,TRANSIENT_HI,North America";
        assertEquals(4, partitioner.partition("regional_archive", "key", csv, 6));
    }

    @Test
    void partitionFallbackUsesModuloWhenTopicHasFewerPartitions() {
        String csv = "333,2026-01-01T00:00:00Z,INST_OVERCURR,Europe";
        assertEquals(3, partitioner.partition("regional_archive", "key", csv, 4));
    }

    @Test
    void southAmericaRoutesToPartitionFive() {
        String csv = "777,2026-01-01T00:00:00Z,RELAY_HEALTHY,South America";
        assertEquals(5, partitioner.partition("regional_archive", "key", csv, 6));
    }

    @Test
    void unknownRegionFallsBackToZero() {
        String csv = "888,2026-01-01T00:00:00Z,UNKNOWN_STATUS,Unknown";
        assertEquals(0, partitioner.partition("regional_archive", "key", csv, 6));
    }

    @Test
    void truncatedCsvMissingGridRegionFallsBackToZeroWithoutThrowing() {
        // Regression test: a record with no fourth field at all (e.g. cut off
        // mid-stream) used to reach csv.substring(thirdComma + 1) only if a
        // third comma existed; a record missing the third comma entirely was
        // already handled, but a record with a *dangling* fourth field boundary
        // must resolve safely too. Should never throw out of a StreamPartitioner.
        String csv = "999,2026-01-01T00:00:00Z,AMP_OVERFLOW";
        assertEquals(0, partitioner.partition("regional_archive", "key", csv, 6));
    }

    @Test
    void gridRegionWithSurroundingWhitespaceStillResolves() {
        // The old implementation used csv.substring(...).trim(), allocating a
        // second string; the index-arithmetic version must still trim correctly.
        String csv = "1000,2026-01-01T00:00:00Z,FREQ_DRIFT, Asia ";
        assertEquals(1, partitioner.partition("regional_archive", "key", csv, 6));
    }
}
