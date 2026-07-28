package com.hsbc.telemetry.processor.config;

import org.apache.kafka.streams.StreamsConfig;
import org.junit.jupiter.api.Test;

import java.util.Properties;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ProcessorConfigTest {

    @Test
    void buildPropertiesContainsRequiredKafkaStreamsSettings() {
        Properties props = ProcessorConfig.buildProperties();

        assertEquals("telemetry-processor-v1", props.get(StreamsConfig.APPLICATION_ID_CONFIG));
        assertEquals("localhost:9092", props.get(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG));
        assertEquals("4", props.get(StreamsConfig.NUM_STREAM_THREADS_CONFIG).toString());
        assertEquals("2000", props.get("max.poll.records").toString());
    }

    @Test
    void buildPropertiesUsesAtLeastOnceProcessingGuarantee() {
        Properties props = ProcessorConfig.buildProperties();

        assertEquals(
                StreamsConfig.AT_LEAST_ONCE,
                props.get(StreamsConfig.PROCESSING_GUARANTEE_CONFIG));

        long cacheMaxBytes = Long.parseLong(
                props.get(StreamsConfig.STATESTORE_CACHE_MAX_BYTES_CONFIG).toString());
        assertTrue(cacheMaxBytes >= 32L * 1024 * 1024);
    }
}
