package com.hsbc.telemetry.producer.config;

public final class ProducerConfig {

    private ProducerConfig() { /* utility class */ }

    public static final String SOURCE_TOPIC = "source";

    /** Number of partitions on the source topic (must match create-topics.sh). */
    public static final int SOURCE_TOPIC_PARTITIONS = 12;

    /** Read from environment so the Docker -e flag can override it at runtime. */
    public static final String BOOTSTRAP_SERVERS =
            System.getenv().getOrDefault("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092");

    /** Default total records if not overridden by CLI arg. */
    public static final long TOTAL_RECORDS = 50_000_000L;

    /**
     * Number of virtual-thread workers that generate + send records in parallel.
     *
     * <p>Set to {@code SOURCE_TOPIC_PARTITIONS} (12) so each virtual thread
     * exclusively "owns" one partition via explicit round-robin assignment.
     * This maximises broker-side write parallelism (each partition is an
     * independent log file), and eliminates partition hot-spotting.
     *
     * <p>Virtual threads (Java 21, JEP 444) are used because:
     * <ul>
     *   <li>They are extremely lightweight (~few KB vs ~1 MB for platform threads).</li>
     *   <li>When {@code producer.send()} blocks (buffer full), the virtual thread
     *       parks its carrier OS thread instead of blocking it, allowing other virtual
     *       threads to make progress without CPU waste.</li>
     *   <li>12 virtual threads running concurrently on 4 CPU cores is handled
     *       efficiently by the JVM scheduler — no OS thread pool saturation.</li>
     * </ul>
     */
    public static final int NUM_PRODUCER_THREADS = SOURCE_TOPIC_PARTITIONS; // 12

    public static final int BATCH_SIZE_BYTES = 128 * 1024; // 128 KB

    public static final int LINGER_MS = 10;

    public static final String COMPRESSION_TYPE = "lz4";

    public static final long BUFFER_MEMORY_BYTES = 64L * 1024 * 1024; // 64 MB

    /** acks=all: wait for full in-sync-replica acknowledgement, not just the leader. */
    public static final String ACKS = "all";

    public static final int MAX_IN_FLIGHT_REQUESTS = 5;

    /**
     * Number of records generated per inner loop iteration before yielding.
     * Small enough to not hold the virtual thread off the CPU for too long.
     */
    public static final int RECORDS_PER_SEND_LOOP = 1_000;
}
