package com.drivestream.producer;

import com.drivestream.engine.PartitionManager;
import com.drivestream.engine.TopicManager;
import com.drivestream.model.TopicMetadata;
import com.drivestream.model.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.Map;

/**
 * Publishes events to topics on DriveStream.
 *
 * Events are routed to partitions based on the key hash (or explicitly
 * specified partition), then appended to the corresponding partition
 * file on Google Drive.
 *
 * <pre>
 * DriveStreamProducer producer = engine.createProducer();
 * producer.send("orders", "order-123", "{\"item\":\"laptop\",\"qty\":1}");
 * producer.send("orders", "order-456", "{\"item\":\"mouse\",\"qty\":2}",
 *               Map.of("source", "web-checkout"));
 * </pre>
 */
public class DriveStreamProducer {

    private static final Logger log = LoggerFactory.getLogger(DriveStreamProducer.class);

    private final TopicManager topicManager;
    private final PartitionManager partitionManager;
    private long totalSent = 0;

    public DriveStreamProducer(TopicManager topicManager, PartitionManager partitionManager) {
        this.topicManager = topicManager;
        this.partitionManager = partitionManager;
    }

    // ── Public API ───────────────────────────────────────────────

    /**
     * Sends an event to a topic. The partition is determined by the key hash.
     *
     * @param topic the topic name
     * @param key   the event key (used for partition routing; may be null)
     * @param value the event payload
     * @return the assigned offset within the partition
     */
    public long send(String topic, String key, String value) throws IOException {
        return send(topic, key, value, null);
    }

    /**
     * Sends an event to a topic with custom headers.
     *
     * @param topic   the topic name
     * @param key     the event key (used for partition routing; may be null)
     * @param value   the event payload
     * @param headers optional key-value headers (may be null)
     * @return the assigned offset within the partition
     */
    public long send(String topic, String key, String value, Map<String, String> headers) throws IOException {
        TopicMetadata meta = topicManager.getTopicMetadata(topic);
        int partition = partitionManager.resolvePartition(key, meta.getPartitionCount());
        return send(topic, partition, key, value, headers);
    }

    /**
     * Sends an event to a specific partition of a topic.
     *
     * @param topic     the topic name
     * @param partition the target partition index
     * @param key       the event key
     * @param value     the event payload
     * @return the assigned offset
     */
    public long send(String topic, int partition, String key, String value) throws IOException {
        return send(topic, partition, key, value, null);
    }

    /**
     * Sends an event to a specific partition with headers.
     *
     * @param topic     the topic name
     * @param partition the target partition index
     * @param key       the event key
     * @param value     the event payload
     * @param headers   optional headers
     * @return the assigned offset
     */
    public long send(String topic, int partition, String key, String value,
                     Map<String, String> headers) throws IOException {
        TopicPartition tp = new TopicPartition(topic, partition);
        long offset = partitionManager.appendEvent(tp, key, value, headers);
        totalSent++;

        log.info("Produced event → {} [offset={}, key='{}', value='{}']",
                tp, offset, key, truncate(value, 50));
        return offset;
    }

    /**
     * Returns the total number of events sent by this producer instance.
     */
    public long getTotalSent() {
        return totalSent;
    }

    // ── Helpers ──────────────────────────────────────────────────

    private String truncate(String s, int maxLen) {
        if (s == null) return "null";
        return s.length() <= maxLen ? s : s.substring(0, maxLen) + "...";
    }
}
