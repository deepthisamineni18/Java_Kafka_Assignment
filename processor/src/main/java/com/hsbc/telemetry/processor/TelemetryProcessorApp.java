package com.hsbc.telemetry.processor;

import com.hsbc.telemetry.processor.config.ProcessorConfig;
import com.hsbc.telemetry.processor.lag.LagMonitor;
import com.hsbc.telemetry.processor.topology.TelemetryTopologyBuilder;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.errors.StreamsUncaughtExceptionHandler;

import java.time.Duration;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;

/**
 * Entry point for the Telemetry Processor application.
 *
 * <h2>What it does</h2>
 * <p>Reads telemetry CSV records from the Kafka {@code source} topic and routes each
 * record to three downstream topics simultaneously:
 * <ul>
 *   <li>{@code critical}         — readingType first char ∈ [A..M] (hazard alerts)</li>
 *   <li>{@code nominal}          — readingType first char ∈ [N..Z] (operational logs)</li>
 *   <li>{@code regional_archive} — <em>all</em> records, partitioned by geographic region</li>
 * </ul>
 *
 * <h2>Shutdown strategy</h2>
 * <p>Kafka Streams is a long-running service — it does not know when the source topic
 * is "done". We detect completion via {@link LagMonitor}, which polls the consumer group
 * lag for the {@code source} topic using the Kafka Admin API. When the lag has been 0
 * for {@link ProcessorConfig#ZERO_LAG_CONFIRMATIONS} consecutive checks (each 3 s apart),
 * it means the Streams app has fully caught up. The monitor then triggers graceful shutdown.
 *
 * <h2>Timing</h2>
 * <p>Wall-clock time for the processing phase starts at {@link KafkaStreams#start()} and
 * ends when the lag monitor signals completion. The elapsed time is printed in both
 * human-readable form and as {@code PROCESSOR_SECONDS=X.XXX} for shell script parsing.
 */
public class TelemetryProcessorApp {

    public static void main(String[] args) throws Exception {
        System.out.println("[Processor] Building Kafka Streams topology...");

        Topology  topology    = TelemetryTopologyBuilder.build();
        Properties streamsProps = ProcessorConfig.buildProperties();
        try (KafkaStreams streams = new KafkaStreams(topology, streamsProps)) {
            CountDownLatch latch = new CountDownLatch(1);

            // Exception handler: shut down cleanly on unrecoverable stream error
            streams.setUncaughtExceptionHandler(ex -> {
                System.err.println(
                        "[Processor] Uncaught stream thread exception: " + ex.getMessage());
                ex.printStackTrace(System.err);
                return StreamsUncaughtExceptionHandler.StreamThreadExceptionResponse
                        .SHUTDOWN_APPLICATION;
            });

            streams.setStateListener((newState, oldState) -> {
                System.out.printf("[Processor] State: %s → %s%n", oldState, newState);
                if (newState == KafkaStreams.State.ERROR
                        || newState == KafkaStreams.State.NOT_RUNNING) {
                    latch.countDown();
                }
            });

            // JVM shutdown hook for Ctrl+C / SIGTERM 
            Runtime.getRuntime().addShutdownHook(Thread.ofVirtual().unstarted(() -> {
                System.out.println("[Processor] SIGTERM received — closing Kafka Streams...");
                streams.close(Duration.ofSeconds(30));
                latch.countDown();
            }));

            // Start Kafka Streams
            long processorStart = System.nanoTime();
            streams.start();

            System.out.println("[Processor] Kafka Streams started with topology:");
            System.out.println(topology.describe());
            System.out.println("[Processor] Monitoring consumer group lag for shutdown signal...");

            // Start lag monitor on a virtual thread 
            // The monitor checks consumer group lag every POLL_INTERVAL_MS.
            // When lag reaches 0 and stays there for ZERO_LAG_CONFIRMATIONS polls,
            // it calls onComplete which closes the streams app and releases the latch.
            Runnable onComplete = () -> {
                double elapsed = (System.nanoTime() - processorStart) / 1_000_000_000.0;
                System.out.println("[Processor]");
                System.out.printf("[Processor] Processing complete.%n");
                System.out.printf("[Processor] Wall-clock time : %.3f s%n", elapsed);
                System.out.println("[Processor]");
                System.out.printf("PROCESSOR_SECONDS=%.3f%n", elapsed);

                streams.close(Duration.ofSeconds(30));
                latch.countDown();
            };

            Thread monitorThread = Thread.ofVirtual().start(
                    new LagMonitor(
                            ProcessorConfig.BOOTSTRAP_SERVERS,
                            ProcessorConfig.APPLICATION_ID,
                            ProcessorConfig.SOURCE_TOPIC,
                            onComplete
                    )
            );

            // Block until processing is done or an error occurs
            latch.await();
            monitorThread.interrupt(); // stop the monitor thread if not already stopped
        }

        System.out.println("[Processor] Shutdown complete.");
    }
}
