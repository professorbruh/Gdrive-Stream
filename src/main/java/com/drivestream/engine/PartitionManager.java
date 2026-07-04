package com.drivestream.engine;

import com.drivestream.model.Event;
import com.drivestream.model.TopicMetadata;
import com.drivestream.model.TopicPartition;
import com.drivestream.storage.GoogleDriveStorageService;
import com.google.gson.Gson;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;

/**
 * Handles event-level read/write operations on partition files stored
 * on Google Drive.
 *
 * Each partition is a single JSON-lines file where each line is a
 * serialized {@link Event}. Events are appended with auto-incrementing
 * offsets.
 */
public class PartitionManager {

    private static final Logger log = LoggerFactory.getLogger(PartitionManager.class);
    private static final Gson GSON = new Gson();

    private final GoogleDriveStorageService storage;
    private final TopicManager topicManager;

    public PartitionManager(GoogleDriveStorageService storage, TopicManager topicManager) {
        this.storage = storage;
        this.topicManager = topicManager;
    }

    // ── Public API ───────────────────────────────────────────────

    /**
     * Appends an event to a specific partition, assigning it the next offset.
     *
     * @param tp    the topic-partition to write to
     * @param key   the event key
     * @param value the event payload
     * @param headers optional headers (may be null)
     * @return the assigned offset
     */
    public synchronized long appendEvent(TopicPartition tp, String key, String value,
                                          Map<String, String> headers) throws IOException {
        String fileId = resolvePartitionFileId(tp);

        // Determine the next offset by reading current events
        long nextOffset = getLatestOffset(tp) + 1;

        Event event = new Event(nextOffset, key, value, Instant.now(), headers);
        String eventJson = GSON.toJson(event);

        storage.appendToFile(fileId, eventJson);

        log.info("Appended event to {} at offset {} (key='{}')", tp, nextOffset, key);
        return nextOffset;
    }

    /**
     * Reads events from a partition starting at a given offset.
     *
     * @param tp        the topic-partition to read from
     * @param fromOffset the starting offset (inclusive)
     * @param maxEvents  maximum number of events to return
     * @return list of events in offset order
     */
    public List<Event> readEvents(TopicPartition tp, long fromOffset, int maxEvents) throws IOException {
        String fileId = resolvePartitionFileId(tp);
        String content = storage.readFile(fileId);

        if (content == null || content.isBlank()) {
            return Collections.emptyList();
        }

        String[] lines = content.split("\n");
        List<Event> events = new ArrayList<>();

        for (String line : lines) {
            String trimmed = line.trim();
            if (trimmed.isEmpty()) continue;

            Event event = GSON.fromJson(trimmed, Event.class);
            if (event.getOffset() >= fromOffset) {
                events.add(event);
                if (events.size() >= maxEvents) {
                    break;
                }
            }
        }

        log.debug("Read {} event(s) from {} (fromOffset={}, max={})",
                events.size(), tp, fromOffset, maxEvents);
        return events;
    }

    /**
     * Returns the highest offset currently in a partition, or -1 if empty.
     */
    public long getLatestOffset(TopicPartition tp) throws IOException {
        String fileId = resolvePartitionFileId(tp);
        String content = storage.readFile(fileId);

        if (content == null || content.isBlank()) {
            return -1;
        }

        String[] lines = content.split("\n");
        long maxOffset = -1;

        // Read from end for efficiency (offsets are sequential)
        for (int i = lines.length - 1; i >= 0; i--) {
            String trimmed = lines[i].trim();
            if (trimmed.isEmpty()) continue;

            Event event = GSON.fromJson(trimmed, Event.class);
            maxOffset = event.getOffset();
            break;  // Last non-empty line has the highest offset
        }

        return maxOffset;
    }

    /**
     * Returns the total number of events in a partition.
     */
    public int getEventCount(TopicPartition tp) throws IOException {
        String fileId = resolvePartitionFileId(tp);
        String content = storage.readFile(fileId);

        if (content == null || content.isBlank()) {
            return 0;
        }

        int count = 0;
        for (String line : content.split("\n")) {
            if (!line.trim().isEmpty()) count++;
        }
        return count;
    }

    /**
     * Determines which partition a key should be routed to.
     *
     * @param key            the event key (may be null for round-robin)
     * @param partitionCount total partitions in the topic
     * @return the selected partition index
     */
    public int resolvePartition(String key, int partitionCount) {
        if (key == null || key.isEmpty()) {
            // Simple round-robin fallback using current time
            return (int) (System.nanoTime() % partitionCount);
        }
        return Math.abs(key.hashCode() % partitionCount);
    }

    // ── Internal ─────────────────────────────────────────────────

    /**
     * Resolves the Google Drive file ID for a given topic-partition.
     */
    private String resolvePartitionFileId(TopicPartition tp) throws IOException {
        TopicMetadata meta = topicManager.getTopicMetadata(tp.getTopic());
        String fileId = meta.getPartitionFileId(tp.getPartition());

        if (fileId == null) {
            throw new IllegalArgumentException(
                    "Partition " + tp.getPartition() + " does not exist in topic '" + tp.getTopic() +
                    "'. Topic has " + meta.getPartitionCount() + " partition(s).");
        }

        return fileId;
    }
}
