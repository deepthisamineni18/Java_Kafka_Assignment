package com.hsbc.telemetry.producer.config;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ProducerConfigTest {

    @Test
    void bootstrapServersUsesEnvironmentOrDefault() {
        String expected = System.getenv()
                .getOrDefault("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092");
        assertEquals(expected, ProducerConfig.BOOTSTRAP_SERVERS);
    }

    @Test
    void producerConfigContainsExpectedDefaults() {
        assertEquals("source", ProducerConfig.SOURCE_TOPIC);
        assertEquals(12, ProducerConfig.SOURCE_TOPIC_PARTITIONS);
        assertEquals(ProducerConfig.SOURCE_TOPIC_PARTITIONS, ProducerConfig.NUM_PRODUCER_THREADS);
        assertEquals(128 * 1024, ProducerConfig.BATCH_SIZE_BYTES);
        assertEquals(10, ProducerConfig.LINGER_MS);
        assertEquals("lz4", ProducerConfig.COMPRESSION_TYPE);
        assertEquals(64L * 1024 * 1024, ProducerConfig.BUFFER_MEMORY_BYTES);
        assertEquals("all", ProducerConfig.ACKS);
        assertEquals(5, ProducerConfig.MAX_IN_FLIGHT_REQUESTS);
        assertEquals(1_000, ProducerConfig.RECORDS_PER_SEND_LOOP);
        assertTrue(ProducerConfig.TOTAL_RECORDS > 0);
    }
}
