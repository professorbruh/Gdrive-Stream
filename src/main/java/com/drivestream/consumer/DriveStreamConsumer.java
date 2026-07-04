package com.drivestream.consumer;

import com.drivestream.engine.OffsetManager;
import com.drivestream.engine.PartitionManager;
import com.drivestream.engine.TopicManager;
import com.drivestream.model.Event;
import com.drivestream.model.TopicMetadata;
import com.drivestream.model.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.*;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Consumes events from topics on DriveStream.
 *
 * Each consumer belongs to a consumer group. Offsets are tracked per
 * group, so different groups can independently consume the same topic
 * data (fan-out pattern, like Kafka consumer groups).
 *
 * <pre>
 * DriveStreamConsumer consumer = engine.createConsumer("analytics");
 * consumer.subscribe("orders", "payments");
 *
 * List&lt;Event&gt; events = consumer.poll(100);  // fetch up to 100 events
 * for (Event e : events) {
 *     process(e);
 * }
 * consumer.commitSync();  // persist offsets to Drive
 *
 * consumer.close();
 * </pre>
 */
public class DriveStreamConsumer {

    private static final Logger log = LoggerFactory.getLogger(DriveStreamConsumer.class);

    private final String groupId;
    private final TopicManager topicManager;
    private final PartitionManager partitionManager;
    private final OffsetManager offsetManager;

    /** Topics this consumer is subscribed to. */
    private final Set<String> subscriptions = new LinkedHashSet<>();

    /**
     * In-memory tracking of the current read position per partition.
     * This is what gets committed when commitSync() is called.
     * Value = the NEXT offset to read (i.e., last processed + 1).
     */
    private final Map<TopicPartition, Long> currentPositions = new LinkedHashMap<>();

    private long totalConsumed = 0;
    private boolean closed = false;

    public DriveStreamConsumer(String groupId, TopicManager topicManager,
                                PartitionManager partitionManager, OffsetManager offsetManager) {
        this.groupId = groupId;
        this.topicManager = topicManager;
        this.partitionManager = partitionManager;
        this.offsetManager = offsetManager;

        log.info("Consumer created for group '{}'", groupId);
    }

    // ── Subscription ─────────────────────────────────────────────
    LinkedHashSet set = new LinkedHashSet();
    /**
     * Subscribes this consumer to one or more topics.
     * Previously subscribed topics are retained.
     */
    public void subscribe(String... topics) throws IOException {
        for (String topic : topics) {
            if (!topicManager.topicExists(topic)) {
                throw new IllegalArgumentException("Topic '" + topic + "' does not exist");
            }
            subscriptions.add(topic);
        }

        // Initialize positions from committed offsets
        for (String topic : topics) {
            TopicMetadata meta = topicManager.getTopicMetadata(topic);
            for (int p = 0; p < meta.getPartitionCount(); p++) {
                TopicPartition tp = new TopicPartition(topic, p);
                if (!currentPositions.containsKey(tp)) {
                    long committed = offsetManager.getCommittedOffset(groupId, tp);
                    // committed offset = next offset to read
                    // -1 means never committed, so start from 0
                    currentPositions.put(tp, committed == -1 ? 0 : committed);
                }
            }
        }

        log.info("Consumer group '{}' subscribed to: {}", groupId, subscriptions);
    }

    /**
     * Unsubscribes from all topics.
     */
    public void unsubscribe() {
        subscriptions.clear();
        currentPositions.clear();
        log.info("Consumer group '{}' unsubscribed from all topics", groupId);
    }

    // ── Polling ──────────────────────────────────────────────────

    /**
     * Polls for new events across all subscribed topic-partitions.
     * Returns events starting from the current position (last committed offset
     * or beginning if never committed).
     *
     * @param maxEvents maximum total events to return across all partitions
     * @return list of events ordered by topic-partition, then offset
     */
    public List<Event> poll(int maxEvents) throws IOException {
        ensureNotClosed();

        if (subscriptions.isEmpty()) {
            log.warn("No subscriptions — call subscribe() first");
            return Collections.emptyList();
        }

        List<Event> allEvents = new ArrayList<>();
        int remaining = maxEvents;

        for (TopicPartition tp : currentPositions.keySet()) {
            if (remaining <= 0) break;

            long fromOffset = currentPositions.get(tp);
            List<Event> partitionEvents = partitionManager.readEvents(tp, fromOffset, remaining);

            if (!partitionEvents.isEmpty()) {
                allEvents.addAll(partitionEvents);
                remaining -= partitionEvents.size();

                // Advance the current position past the last read event
                long lastReadOffset = partitionEvents.getLast().getOffset();
                currentPositions.put(tp, lastReadOffset + 1);
            }
        }

        totalConsumed += allEvents.size();
        if (!allEvents.isEmpty()) {
            log.info("Consumer '{}' polled {} event(s) from {} partition(s)",
                    groupId, allEvents.size(), currentPositions.size());
        }

        return allEvents;
    }

    // ── Offset Management ────────────────────────────────────────

    /**
     * Commits all current positions to Google Drive.
     * After this call, the next consumer instance with the same group ID
     * will resume from these positions.
     */
    public void commitSync() throws IOException {
        ensureNotClosed();

        for (Map.Entry<TopicPartition, Long> entry : currentPositions.entrySet()) {
            offsetManager.commitOffset(groupId, entry.getKey(), entry.getValue());
        }

        log.info("Consumer '{}' committed offsets: {}", groupId, currentPositions);
    }

    /**
     * Seeks to the beginning of a specific partition.
     * The next poll() will return events from offset 0.
     */
    public void seekToBeginning(TopicPartition tp) {
        ensureNotClosed();
        currentPositions.put(tp, 0L);
        log.info("Consumer '{}' seeked to beginning of {}", groupId, tp);
    }

    /**
     * Seeks to the end of a specific partition.
     * The next poll() will return no events (until new ones are produced).
     */
    public void seekToEnd(TopicPartition tp) throws IOException {
        ensureNotClosed();
        long latestOffset = partitionManager.getLatestOffset(tp);
        currentPositions.put(tp, latestOffset + 1);
        log.info("Consumer '{}' seeked to end of {} (offset={})", groupId, tp, latestOffset + 1);
    }

    /**
     * Seeks to a specific offset in a partition.
     */
    public void seek(TopicPartition tp, long offset) {
        ensureNotClosed();
        currentPositions.put(tp, offset);
        log.info("Consumer '{}' seeked to offset {} on {}", groupId, offset, tp);
    }

    // ── Lifecycle ────────────────────────────────────────────────

    /**
     * Closes this consumer, releasing any resources.
     */
    public void close() {
        if (!closed) {
            closed = true;
            subscriptions.clear();
            currentPositions.clear();
            log.info("Consumer '{}' closed (total consumed: {})", groupId, totalConsumed);
        }
    }

    // ── Status ───────────────────────────────────────────────────

    public String getGroupId() {
        return groupId;
    }

    public Set<String> getSubscriptions() {
        return Collections.unmodifiableSet(subscriptions);
    }

    public Map<TopicPartition, Long> getCurrentPositions() {
        return Collections.unmodifiableMap(currentPositions);
    }

    public long getTotalConsumed() {
        return totalConsumed;
    }

    // ── Internal ─────────────────────────────────────────────────

    private void ensureNotClosed() {
        if (closed) {
            throw new IllegalStateException("Consumer is closed");
        }
    }


    private static boolean isNumber(char s){
        return s >= '0' && s <='9';
    }
}

