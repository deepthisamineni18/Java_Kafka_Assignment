package com.hsbc.telemetry.processor.topology;

import com.hsbc.telemetry.processor.config.ProcessorConfig;
import com.hsbc.telemetry.processor.routing.RegionPartitioner;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.kstream.Branched;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Named;
import org.apache.kafka.streams.kstream.Produced;

/**
 * Builds the Kafka Streams topology for routing telemetry data.
 *
 * <p>Optimised for zero heap-allocation overhead by performing routing checks
 * directly on raw CSV strings instead of parsing them into intermediate Java objects.
 */
public final class TelemetryTopologyBuilder {

    private TelemetryTopologyBuilder() { /* utility */ }

    public static Topology build() {
        StreamsBuilder builder = new StreamsBuilder();

        // 1. Consume from the source topic
        KStream<String, String> sourceStream = builder.stream(ProcessorConfig.SOURCE_TOPIC);

        // 2. Branch records into 'critical' and 'nominal' topics
        // Zero-allocation character parsing is done directly on the value string.
        sourceStream.split(Named.as("telemetry-branch-"))
            .branch(
                (key, value) -> isCriticalCsv(value),
                Branched.withConsumer(ks -> ks.to(ProcessorConfig.CRITICAL_TOPIC))
            )
            .branch(
                (key, value) -> isNominalCsv(value),
                Branched.withConsumer(ks -> ks.to(ProcessorConfig.NOMINAL_TOPIC))
            );

        // 3. Simultaneously route all records to the regional_archive topic.
        // The RegionPartitioner determines the target partition based on gridRegion.
        sourceStream.to(
            ProcessorConfig.REGIONAL_ARCHIVE,
            Produced.with(Serdes.String(), Serdes.String(), new RegionPartitioner())
        );

        return builder.build();
    }

    /**
     * Zero-allocation lookup of the first character of the readingType field.
     *
     * <p>CSV structure: sensorId,timestamp,readingType,gridRegion
     *
     * <p>Bounds-checked: a truncated/malformed record (e.g. a trailing comma
     * with no readingType at all, which would previously make
     * {@code charAt(secondComma + 1)} throw a
     * {@code StringIndexOutOfBoundsException}) must never throw here. An
     * uncaught exception in a branch predicate kills the Kafka Streams
     * thread and, via our {@code SHUTDOWN_APPLICATION} uncaught-exception
     * handler, takes down the entire application — a single bad sensor
     * payload becoming an unrecoverable poison pill. Returns {@code '\0'}
     * (matches neither branch) for anything that can't be parsed.
     */
    private static char readingTypeFirstChar(String csv) {
        if (csv == null || csv.isEmpty()) {
            return '\0';
        }
        int firstComma = csv.indexOf(',');
        if (firstComma == -1) return '\0';
        int secondComma = csv.indexOf(',', firstComma + 1);
        if (secondComma == -1) return '\0';

        int readingTypeStart = secondComma + 1;
        if (readingTypeStart >= csv.length()) {
            // Trailing comma with an empty readingType field — malformed,
            // but must not throw.
            return '\0';
        }

        return Character.toUpperCase(csv.charAt(readingTypeStart));
    }

    /**
     * Determines if the readingType field starts with characters 'A' through 'M'.
     */
    static boolean isCriticalCsv(String csv) {
        char firstChar = readingTypeFirstChar(csv);
        return firstChar >= 'A' && firstChar <= 'M';
    }

    /**
     * Determines if the readingType field starts with characters 'N' through 'Z'.
     */
    static boolean isNominalCsv(String csv) {
        char firstChar = readingTypeFirstChar(csv);
        return firstChar >= 'N' && firstChar <= 'Z';
    }
}
