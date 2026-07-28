package com.hsbc.telemetry.processor.lag;

import com.hsbc.telemetry.processor.config.ProcessorConfig;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.ConsumerGroupDescription;
import org.apache.kafka.clients.admin.ListOffsetsResult.ListOffsetsResultInfo;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.TopicPartitionInfo;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Properties;

/**
 * Monitors the consumer group lag for the source topic to detect completion.
 *
 * <p>Since the assignment runs as a batch pipeline (50M records produced, then
 * processed, then verified), Kafka Streams needs a way to know when it has finished
 * processing the input.
 *
 * <p>This monitor runs on a separate thread and uses the AdminClient to compare
 * the consumer group's committed offsets with the topic's log-end offsets.
 *
 * <p>To prevent premature shutdown (e.g. before the processor joins the group or during
 * temporary rebalances), the monitor requires:
 * <ol>
 *   <li>The consumer group must have at least one active member (i.e. Streams is running).</li>
 *   <li>The total lag must be 0 for {@link ProcessorConfig#ZERO_LAG_CONFIRMATIONS}
 *       consecutive checks.</li>
 * </ol>
 */
public class LagMonitor implements Runnable {

    private final String bootstrapServers;
    private final String groupId;
    private final String topicName;
    private final Runnable onComplete;

    public LagMonitor(String bootstrapServers, String groupId,
            String topicName, Runnable onComplete) {
        this.bootstrapServers = bootstrapServers;
        this.groupId = groupId;
        this.topicName = topicName;
        this.onComplete = onComplete;
    }

    @Override
    public void run() {
        Properties props = new Properties();
        props.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, 10000);

        try (AdminClient adminClient = AdminClient.create(props)) {
            int zeroLagStreak = 0;

            while (!Thread.currentThread().isInterrupted()) {
                try {
                    Thread.sleep(ProcessorConfig.LAG_POLL_INTERVAL_MS);

                    // 1. Verify consumer group is active
                    ConsumerGroupDescription groupDesc = adminClient
                            .describeConsumerGroups(Collections.singleton(groupId))
                            .describedGroups()
                            .get(groupId)
                            .get();

                    if (groupDesc.members().isEmpty()) {
                        System.out.println(
                                "[LagMonitor] Waiting for Streams processor to join the group...");
                        zeroLagStreak = 0;
                        continue;
                    }

                    // 2. Resolve partitions for the topic
                    TopicDescription topicDesc = adminClient
                            .describeTopics(Collections.singleton(topicName))
                            .allTopicNames()
                            .get()
                            .get(topicName);

                    Map<TopicPartition, OffsetSpec> partitions = new HashMap<>();
                    for (TopicPartitionInfo partitionInfo : topicDesc.partitions()) {
                        partitions.put(
                                new TopicPartition(topicName, partitionInfo.partition()),
                                OffsetSpec.latest());
                    }

                    // 3. Fetch log end-offsets (latest offsets on broker)
                    Map<TopicPartition, ListOffsetsResultInfo> endOffsetsResult = adminClient
                            .listOffsets(partitions)
                            .all()
                            .get();

                    // 4. Fetch group committed offsets
                    Map<TopicPartition, OffsetAndMetadata> groupOffsets = adminClient
                            .listConsumerGroupOffsets(groupId)
                            .partitionsToOffsetAndMetadata()
                            .get();

                    // 5. Calculate total lag across all partitions
                    long totalLag = 0;
                    long totalLogSize = 0;
                    long totalCommitted = 0;

                    for (TopicPartition tp : partitions.keySet()) {
                        long endOffset = endOffsetsResult.get(tp).offset();
                        OffsetAndMetadata committed = groupOffsets.get(tp);
                        long committedOffset = committed != null ? committed.offset() : 0;

                        totalLogSize += endOffset;
                        totalCommitted += committedOffset;
                        totalLag += Math.max(0, endOffset - committedOffset);
                    }

                    if (totalLogSize > 0) {
                        double progressPct = (totalCommitted * 100.0) / totalLogSize;
                        System.out.printf(
                                "[LagMonitor] Processed %,d / %,d records (%.2f%%) "
                                        + "| Active Lag: %,d%n",
                                totalCommitted,
                                totalLogSize,
                                progressPct,
                                totalLag);
                    } else {
                        System.out.println("[LagMonitor] Source topic is empty.");
                    }

                    if (totalLag == 0 && totalLogSize > 0) {
                        zeroLagStreak++;
                        if (zeroLagStreak >= ProcessorConfig.ZERO_LAG_CONFIRMATIONS) {
                            System.out.println(
                                    "[LagMonitor] Zero lag confirmed. Triggering completion...");
                            onComplete.run();
                            break;
                        } else {
                            System.out.printf(
                                    "[LagMonitor] Zero lag detected. Confirmation %d/%d...%n",
                                    zeroLagStreak, ProcessorConfig.ZERO_LAG_CONFIRMATIONS);
                        }
                    } else {
                        zeroLagStreak = 0;
                    }

                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    break;
                } catch (Exception e) {
                    System.err.println("[LagMonitor] Error checking lag: " + e.getMessage());
                    zeroLagStreak = 0;
                }
            }
        }
        System.out.println("[LagMonitor] Stopped.");
    }
}
