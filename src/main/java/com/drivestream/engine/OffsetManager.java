package com.drivestream.engine;

import com.drivestream.model.ConsumerOffsets;
import com.drivestream.model.TopicPartition;
import com.drivestream.storage.GoogleDriveStorageService;
import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;

/**
 * Manages consumer group offsets stored on Google Drive.
 *
 * Offsets are persisted in a single {@code offsets.json} file in the root
 * Drive folder. The file contains a JSON structure mapping:
 *   consumerGroup → topic → partition → committedOffset
 *
 * Each commit performs a read-modify-write cycle on the file.
 */
public class OffsetManager {

    private static final Logger log = LoggerFactory.getLogger(OffsetManager.class);
    private static final String OFFSETS_FILE = "offsets.json";
    private static final Gson GSON = new GsonBuilder().setPrettyPrinting().create();

    private final GoogleDriveStorageService storage;
    private final String rootFolderId;

    /** Drive file ID for offsets.json, resolved lazily. */
    private String offsetsFileId;

    public OffsetManager(GoogleDriveStorageService storage, String rootFolderId) {
        this.storage = storage;
        this.rootFolderId = rootFolderId;
    }

    // ── Public API ───────────────────────────────────────────────

    /**
     * Commits an offset for a consumer group on a specific topic-partition.
     * The committed offset represents the next event the consumer should read
     * (i.e., the last successfully processed offset + 1).
     *
     * @param groupId the consumer group ID
     * @param tp      the topic-partition
     * @param offset  the offset to commit (next offset to read)
     */
    public synchronized void commitOffset(String groupId, TopicPartition tp, long offset) throws IOException {
        ConsumerOffsets offsets = loadOffsets();
        offsets.setOffset(groupId, tp.getTopic(), tp.getPartition(), offset);
        saveOffsets(offsets);

        log.info("Committed offset {} for group '{}' on {}", offset, groupId, tp);
    }

    /**
     * Returns the committed offset for a consumer group on a topic-partition.
     *
     * @return the committed offset, or -1 if no offset has been committed
     *         (meaning the consumer should start from the beginning)
     */
    public synchronized long getCommittedOffset(String groupId, TopicPartition tp) throws IOException {
        ConsumerOffsets offsets = loadOffsets();
        long offset = offsets.getOffset(groupId, tp.getTopic(), tp.getPartition());
        log.debug("Committed offset for group '{}' on {}: {}", groupId, tp, offset);
        return offset;
    }

    /**
     * Resets all offsets for a consumer group on a specific topic.
     * After reset, the consumer will re-read from the beginning.
     */
    public synchronized void resetOffsets(String groupId, String topic) throws IOException {
        ConsumerOffsets offsets = loadOffsets();
        offsets.resetOffsets(groupId, topic);
        saveOffsets(offsets);

        log.info("Reset offsets for group '{}' on topic '{}'", groupId, topic);
    }

    /**
     * Returns the full consumer offsets state (for debugging/display).
     */
    public synchronized ConsumerOffsets getAllOffsets() throws IOException {
        return loadOffsets();
    }

    // ── Internal ─────────────────────────────────────────────────

    /**
     * Loads the offsets.json from Drive.
     */
    private ConsumerOffsets loadOffsets() throws IOException {
        ensureOffsetsFileExists();

        String content = storage.readFile(offsetsFileId);
        if (content == null || content.isBlank()) {
            return new ConsumerOffsets();
        }

        ConsumerOffsets offsets = GSON.fromJson(content, ConsumerOffsets.class);
        return offsets != null ? offsets : new ConsumerOffsets();
    }

    /**
     * Persists the offsets state back to Drive.
     */
    private void saveOffsets(ConsumerOffsets offsets) throws IOException {
        ensureOffsetsFileExists();
        String json = GSON.toJson(offsets);
        storage.updateFile(offsetsFileId, json);
    }

    /**
     * Ensures offsets.json exists in the root folder.
     */
    private void ensureOffsetsFileExists() throws IOException {
        if (offsetsFileId != null) {
            return;
        }

        offsetsFileId = storage.findFileByName(OFFSETS_FILE, rootFolderId);
        if (offsetsFileId == null) {
            log.info("Creating {} in root folder", OFFSETS_FILE);
            offsetsFileId = storage.createFile(OFFSETS_FILE, rootFolderId, "{}");
        }
    }
}
