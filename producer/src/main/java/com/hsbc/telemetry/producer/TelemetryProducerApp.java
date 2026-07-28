package com.hsbc.telemetry.producer;

import com.hsbc.telemetry.producer.config.ProducerConfig;
import com.hsbc.telemetry.producer.kafka.HighThroughputProducer;

/**
 * Entry point for the Telemetry Producer application.
 *
 * <p>Generates {@code TOTAL_RECORDS} mock IoT power-grid telemetry records in CSV format
 * and produces them asynchronously to the Kafka {@code source} topic.
 *
 * <p>Usage (standalone):
 * <pre>
 *   java -jar producer-1.0.jar [totalRecords]
 * </pre>
 *
 * <p>When invoked with no argument, defaults to {@link ProducerConfig#TOTAL_RECORDS}.
 *
 * <p>On completion, prints:
 * <ul>
 *   <li>Human-readable summary (records produced, wall-clock time, throughput)</li>
 *   <li>{@code PRODUCER_SECONDS=X.XX} — machine-readable for the shell timing report</li>
 * </ul>
 */
public class TelemetryProducerApp {

    public static void main(String[] args) throws Exception {
        // Allow overriding total records via command-line arg (used by demo mode)
        long totalRecords = ProducerConfig.TOTAL_RECORDS;
        if (args.length > 0) {
            totalRecords = Long.parseLong(args[0]);
        }

        System.out.printf("[Producer] Starting — will produce %,d records to topic '%s'%n",
                totalRecords, ProducerConfig.SOURCE_TOPIC);
        System.out.printf(
                "[Producer] Bootstrap: %s | Threads: %d | Batch: %d KB | Compression: %s%n",
                ProducerConfig.BOOTSTRAP_SERVERS,
                ProducerConfig.NUM_PRODUCER_THREADS,
                ProducerConfig.BATCH_SIZE_BYTES / 1024,
                ProducerConfig.COMPRESSION_TYPE);

        long wallStart = System.nanoTime();

        try (HighThroughputProducer producer = new HighThroughputProducer()) {
            producer.produce(totalRecords);
        }

        long wallEnd  = System.nanoTime();
        double elapsed = (wallEnd - wallStart) / 1_000_000_000.0;
        double throughput = totalRecords / elapsed;

        System.out.println("[Producer]");
        System.out.printf("[Producer] Records produced : %,d%n", totalRecords);
        System.out.printf("[Producer] Wall-clock time  : %.3f s%n", elapsed);
        System.out.printf("[Producer] Throughput       : %,.0f records/s%n", throughput);
        System.out.println("[Producer]");
        // Machine-readable output for the shell timing report
        System.out.printf("PRODUCER_SECONDS=%.3f%n", elapsed);
    }
}
