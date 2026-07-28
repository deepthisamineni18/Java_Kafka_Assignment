package com.hsbc.telemetry.producer.kafka;

import com.hsbc.telemetry.producer.config.ProducerConfig;
import com.hsbc.telemetry.producer.generator.TelemetryGenerator;
import com.hsbc.telemetry.producer.generator.TelemetryRecord;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArraySerializer;

import java.nio.charset.StandardCharsets;
import java.util.Properties;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicLong;

/**
 * High-throughput Kafka producer for IoT telemetry records.
 *
 * <h2>Threading Model — Virtual Threads (Java 21, JEP 444)</h2>
 * <p>The producer spawns {@code NUM_PRODUCER_THREADS} virtual threads
 * (one per source topic partition) via {@link Executors#newVirtualThreadPerTaskExecutor()}.
 * Each virtual thread:
 * <ol>
 *   <li>Owns a thread-local {@link StringBuilder} (reset per record, never reallocated).</li>
 *   <li>Generates records in a tight loop using {@link TelemetryGenerator#generate}.</li>
 *   <li>Sends each record to a <em>specific partition</em> (round-robin by sequence).
 *       Explicit partition assignment avoids sticky-partition contention between threads
 *       and maximises broker-side parallel I/O (each partition is an independent log file).</li>
 *   <li>Calls {@link KafkaProducer#send} <em>asynchronously</em> with a callback
 *       that releases an in-flight permit and logs any delivery failure; we still
 *       rely on {@link KafkaProducer#flush()} at the end as a final drain/confirm.</li>
 * </ol>
 *
 * <h2>Why one shared KafkaProducer?</h2>
 * <p>{@link KafkaProducer} is internally thread-safe. Using a single instance across
 * all 12 virtual threads allows the producer's internal batch buffers to be shared and
 * filled faster, improving compression efficiency and reducing the number of network
 * connections to the broker.
 *
 * <h2>Backpressure</h2>
 * <p>A {@link Semaphore} with {@link #MAX_IN_FLIGHT_RECORDS} permits caps the number
 * of records that are sent but not yet acknowledged by the broker at any moment. A
 * permit is acquired before each {@code send()} and released in that send's callback,
 * so this is a real bound on unacknowledged, in-memory data regardless of how many
 * worker threads are running concurrently.
 *
 * <h2>Delivery Guarantee</h2>
 * <p>{@code acks=all} + {@code enable.idempotence=true} ensure records are not lost on
 * a transient broker/leader issue and are not reordered even with multiple in-flight
 * requests per connection. {@link KafkaProducer#flush()} is still called after all
 * virtual threads complete as a final drain, so the timing measurement covers actual
 * delivery, not just dispatch.
 */
public final class HighThroughputProducer implements AutoCloseable {

    private final KafkaProducer<byte[], byte[]> kafkaProducer;

    /** Shared atomic counter for cross-thread progress logging. */
    private final AtomicLong sentCounter = new AtomicLong(0);

    public HighThroughputProducer() {
        this.kafkaProducer = new KafkaProducer<>(buildProperties());
    }

    /**
     * Bounds the number of records that are sent-but-not-yet-acknowledged at
     * any moment. Previously this permit count (numThreads * 2 = 24) was
     * acquired once per *worker thread submission* (only 12 acquisitions,
     * ever) and released only when an entire multi-million-record worker
     * finished — so with 24 permits and only 12 threads it never actually
     * blocked anything. It looked like backpressure but was a no-op; the
     * only real bound on memory was KafkaProducer's internal buffer.memory.
     * Now a permit is acquired per record and released in the send callback
     * once the broker acknowledges (or the send fails), so this directly
     * caps in-flight, unacknowledged records regardless of how many worker
     * threads are running.
     */
    private static final int MAX_IN_FLIGHT_RECORDS = 50_000;

    /**
     * Produces {@code totalRecords} telemetry records to the {@code source} topic,
     * then blocks until all records are flushed and acknowledged by the broker.
     *
     * @param totalRecords total number of records to generate and send
     * @throws InterruptedException if the calling thread is interrupted while waiting
     */
    public void produce(long totalRecords) throws InterruptedException {
        int  numThreads   = ProducerConfig.NUM_PRODUCER_THREADS; // 12
        long recordsEach  = totalRecords / numThreads;
        long remainder    = totalRecords % numThreads;

        Semaphore inFlightPermits = new Semaphore(MAX_IN_FLIGHT_RECORDS);

        /*
         * Executors.newVirtualThreadPerTaskExecutor() creates a new virtual thread
         * for every submitted task. try-with-resources calls executor.close() which
         * calls shutdown() + awaitTermination(Long.MAX_VALUE) — we wait for all
         * virtual threads to finish before proceeding to flush().
         */
        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            for (int t = 0; t < numThreads; t++) {
                final long startSeq   = (long) t * recordsEach;
                // Last thread absorbs any remainder from integer division
                final long count      = (t == numThreads - 1)
                        ? recordsEach + remainder
                        : recordsEach;
                final int  threadIdx  = t;

                executor.submit(() -> runWorker(startSeq, count, threadIdx, totalRecords, inFlightPermits));
            }
        } // blocks here until all virtual threads complete (executor.close())

        /*
         * flush() waits for all asynchronous sends to be acknowledged by the broker.
         * Without this, the JVM could exit with records still buffered or in-flight.
         */
        System.out.println("[Producer] All threads done. Flushing to broker...");
        kafkaProducer.flush();
        System.out.printf("[Producer] Flush complete. Total sent: %,d records.%n",
                sentCounter.get());
    }

    /**
     * Worker body executed by each virtual thread.
     *
     * <p>Uses a single thread-local {@link StringBuilder} that is reset (not reallocated)
     * between records — this is the key to minimising GC pressure in the hot path.
     * At 50 M records, avoiding even one extra allocation per record saves ~6 GB of
     * young-gen churn.
     *
     * <p>Partition assignment uses explicit round-robin:
     * {@code partition = (int)(localSeq % NUM_PARTITIONS)}.
     * Combined with one virtual thread per starting-offset, records are spread
     * evenly across all 12 source topic partitions.
     *
     * @param startSeq   global sequence number for this thread's first record
     * @param count      number of records this thread must produce
     * @param threadIdx  thread index (used for diagnostic logging)
     * @param totalRecords total across all threads (used for progress percentage)
     */
    private void runWorker(
            long startSeq, long count, int threadIdx, long totalRecords,
            Semaphore inFlightPermits) {
        // Per-thread StringBuilder: allocated once, reset via setLength(0) per record.
        StringBuilder sb    = new StringBuilder(80);
        String        topic = ProducerConfig.SOURCE_TOPIC;
        int           parts = ProducerConfig.SOURCE_TOPIC_PARTITIONS;

        for (long i = 0; i < count; i++) {
            long seq = startSeq + i;

            TelemetryRecord record = TelemetryGenerator.generate(seq);

            // Serialise to bytes without creating an intermediate String object
            // (StringBuilder.toString() is unavoidable for getBytes; we minimise other allocs)
            sb.setLength(0);
            record.appendCsv(sb);
            byte[] value     = sb.toString().getBytes(StandardCharsets.UTF_8);
            int    partition = (int)(i % parts); // explicit round-robin

            // Blocks this virtual thread (parking its carrier, not burning CPU)
            // once MAX_IN_FLIGHT_RECORDS records are outstanding across all
            // worker threads. This is the actual bound on how much unacknowledged
            // data can accumulate — the old thread-count semaphore never did this.
            try {
                inFlightPermits.acquire();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }

            // Asynchronous send with a callback: releases the permit once the
            // broker acknowledges (or the send definitively fails), and logs
            // failures instead of silently dropping them.
            kafkaProducer.send(new ProducerRecord<>(topic, partition, null, value), (metadata, exception) -> {
                inFlightPermits.release();
                if (exception != null) {
                    System.err.println("[Producer] Send failed for seq=" + seq + ": " + exception);
                }
            });

            long sent = sentCounter.incrementAndGet();

            // Log progress every 5 million records (across all threads)
            if (sent % 5_000_000L == 0) {
                double pct = (sent * 100.0) / totalRecords;
                System.out.printf("[Producer] Progress: %,d / %,d records sent (%.1f%%)%n",
                        sent, totalRecords, pct);
            }
        }
    }

    /**
     * Constructs the {@link Properties} for the {@link KafkaProducer}.
     *
     * <p>Key tuning decisions (see {@link ProducerConfig} javadoc for full rationale):
     * <ul>
     *   <li>{@code batch.size=131072} — 128 KB batches fill quickly with 12 threads</li>
     *   <li>{@code linger.ms=10}      — 10ms window to accumulate records per batch</li>
     *   <li>{@code compression.type=lz4} — fast, high-ratio compression for CSV</li>
     *   <li>{@code acks=all}          — full ISR acknowledgement; no silent data loss</li>
     *   <li>{@code enable.idempotence=true} — no duplicate/reordered records on retry</li>
     *   <li>{@code retries=MAX_VALUE} with {@code delivery.timeout.ms=120000} —
     *       transient errors are retried instead of silently dropped</li>
     * </ul>
     */
    private static Properties buildProperties() {
        Properties props = new Properties();
        props.put("bootstrap.servers",                         ProducerConfig.BOOTSTRAP_SERVERS);
        props.put("key.serializer",                            ByteArraySerializer.class.getName());
        props.put("value.serializer",                          ByteArraySerializer.class.getName());
        // acks=all: wait for full ISR acknowledgement, not just the leader.
        // With acks=1 (the old setting) a leader crash/migration before
        // replication silently drops the record — the producer thinks it
        // succeeded, but it's gone.
        props.put("acks",                                      ProducerConfig.ACKS);
        props.put("batch.size",                                ProducerConfig.BATCH_SIZE_BYTES);
        props.put("linger.ms",                                 ProducerConfig.LINGER_MS);
        props.put("compression.type",                          ProducerConfig.COMPRESSION_TYPE);
        props.put("buffer.memory",                             ProducerConfig.BUFFER_MEMORY_BYTES);
        props.put(
                "max.in.flight.requests.per.connection",
                ProducerConfig.MAX_IN_FLIGHT_REQUESTS);
        // Larger OS socket send/receive buffers reduce kernel-level copy overhead
        props.put("send.buffer.bytes",                         131_072);   // 128 KB
        props.put("receive.buffer.bytes",                      65_536);    // 64 KB
        // Idempotence requires retries to be meaningful; retries=0 meant any
        // transient error (broker restart, timeout, leader election) was a
        // permanent, silent data loss. Bounded retries + idempotence gives
        // exactly-once-per-partition delivery even with max.in.flight > 1,
        // without allowing the sequence reordering that unbounded in-flight
        // retries could otherwise introduce.
        props.put("retries",                                   Integer.MAX_VALUE);
        props.put("delivery.timeout.ms",                       120_000);
        // Idempotence enabled: the producer tags each batch with a sequence
        // number so the broker can detect and reject duplicate retries and
        // preserve ordering per partition, even with 5 in-flight requests.
        props.put("enable.idempotence",                        "true");
        // Metadata refresh every 5 minutes (reduces metadata request overhead)
        props.put("metadata.max.age.ms",                       300_000);
        return props;
    }

    @Override
    public void close() {
        kafkaProducer.close();
    }
}
