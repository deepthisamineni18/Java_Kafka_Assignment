package com.hsbc.telemetry.processor.config;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsConfig;

import java.util.Properties;

/**
 * Centralised configuration for the TelemetryProcessor Kafka Streams application.
 *
 * <h2>Throughput vs. latency trade-offs</h2>
 * <p>All settings are tuned for <em>maximum throughput</em> on a constrained 2 GB node:
 * <ul>
 *   <li>Larger poll batches ({@code max.poll.records=2000}) reduce per-poll overhead.</li>
 *   <li>Larger fetch buffers ({@code fetch.min.bytes=65536}) allow the consumer to
 *       wait for a full 64 KB chunk before returning, reducing fetch round-trips.</li>
 *   <li>32 MB record cache ({@code statestore.cache.max.bytes.buffering}) lets Kafka Streams
 *       batch internal state-store writes; our stateless topology benefits less from this
 *       but it still buffers downstream sink writes, reducing flush frequency.</li>
 *   <li>4 stream threads ({@code num.stream.threads}) fully utilises all 4 CPU cores.
 *       Each thread independently handles a subset of the source topic's 12 partitions
 *       (3 partitions per thread on average).</li>
 *   <li>{@code at_least_once} processing avoids the two-phase-commit overhead of
 *       {@code exactly_once_v2}, which would halve throughput due to transactional
 *       producer setup and epoch management.</li>
 * </ul>
 *
 * <h2>Memory budget for Kafka Streams (400 MB heap)</h2>
 * <ul>
 *   <li>Record cache: 32 MB</li>
 *   <li>Consumer fetch buffers: ~24 MB (max.partition.fetch.bytes=2MB × 12 partitions)</li>
 *   <li>Thread stacks + JVM overhead: ~50 MB</li>
 *   <li>Working set (records in-flight): ~100 MB peak</li>
 *   <li>Available for GC nursery: ~194 MB (comfortable for G1GC)</li>
 * </ul>
 */
public final class ProcessorConfig {

    private ProcessorConfig() { /* static utility */ }

    // Kafka addresses 
    public static final String BOOTSTRAP_SERVERS =
            System.getenv().getOrDefault("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092");

    // Topic names 
    public static final String SOURCE_TOPIC      = "source";
    public static final String CRITICAL_TOPIC    = "critical";
    public static final String NOMINAL_TOPIC     = "nominal";
    public static final String REGIONAL_ARCHIVE  = "regional_archive";

    // Kafka Streams identity 
    /** Consumer group ID = application.id. Must be unique per logical pipeline. */
    public static final String APPLICATION_ID    = "telemetry-processor-v1";

    // Shutdown detection 
    /** How many consecutive zero-lag polls before declaring processing complete. */
    public static final int ZERO_LAG_CONFIRMATIONS = 5;
    /** How long to wait between lag polls (milliseconds). */
    public static final long LAG_POLL_INTERVAL_MS  = 3_000;

    // Build Kafka Streams properties 
    public static Properties buildProperties() {
        Properties p = new Properties();

        // Identity
        p.put(StreamsConfig.APPLICATION_ID_CONFIG,   APPLICATION_ID);
        p.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP_SERVERS);

        // Default Serdes: String/String (our CSV values are plain text)
        p.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG,   Serdes.String().getClass());
        p.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.String().getClass());

        // Threading 
        // 4 threads fully utilise the 4 CPU cores allocated to the container.
        // Each thread owns a subset of source partitions; no lock contention
        // between threads because this is a stateless fan-out topology.
        p.put(StreamsConfig.NUM_STREAM_THREADS_CONFIG, 4);

        //  Record cache (internal buffer before downstream writes)
        // 32 MB: allows Kafka Streams to batch multiple records before flushing
        // downstream sinks, reducing network calls to the broker.
        p.put(StreamsConfig.STATESTORE_CACHE_MAX_BYTES_CONFIG, 32L * 1024 * 1024);

        // Commit interval 
        // Commit offsets every 2 seconds. Less frequent than default (30 s) so
        // the lag monitor gets accurate reads within a reasonable window.
        p.put(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, 2_000);

        // Processing guarantee 
        // at_least_once: avoids transactional producer overhead (no 2PC needed).
        // Our topology is idempotent: duplicate records in the output topics are
        // acceptable for this workload.
        p.put(StreamsConfig.PROCESSING_GUARANTEE_CONFIG, StreamsConfig.AT_LEAST_ONCE);

        // Consumer tuning 
        // Pull 2000 records per poll (default: 500). Larger batches amortise
        // per-poll overhead (rebalance checks, heartbeat, metadata refresh).
        p.put("max.poll.records",                2_000);

        // Wait for at least 64 KB of data before returning a fetch response.
        // Reduces fetch round-trips when the source topic has many small records.
        p.put("fetch.min.bytes",                 65_536);

        // Wait up to 100 ms for fetch.min.bytes to accumulate.
        p.put("fetch.max.wait.ms",               100);

        // Max 2 MB per partition per fetch request. With 12 partitions and 4 threads
        // (3 partitions each), peak fetch memory = 3 × 2 MB × 4 threads = 24 MB.
        p.put("max.partition.fetch.bytes",       2 * 1024 * 1024);

        // State dir 
        // Stateless topology uses this only for checkpoint files (tiny).
        // Configurable via env var for Docker container volume mounts.
        p.put(StreamsConfig.STATE_DIR_CONFIG,
                System.getenv().getOrDefault("KAFKA_STATE_DIR", "/tmp/kafka-streams-state"));

        return p;
    }
}
