package com.drivestream.engine;

import com.drivestream.model.TopicMetadata;
import com.drivestream.storage.GoogleDriveStorageService;
import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.google.gson.reflect.TypeToken;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.lang.reflect.Type;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Manages topic lifecycle on Google Drive.
 *
 * Topics are registered in a central {@code topics-metadata.json} file
 * in the root Drive folder. Each topic has its own sub-folder containing
 * one JSON file per partition.
 */
public class TopicManager {

    private static final Logger log = LoggerFactory.getLogger(TopicManager.class);
    private static final String METADATA_FILE = "topics-metadata.json";
    private static final Gson GSON = new GsonBuilder().setPrettyPrinting().create();
    private static final Type METADATA_MAP_TYPE =
            new TypeToken<Map<String, TopicMetadata>>() {}.getType();

    private final GoogleDriveStorageService storage;
    private final String rootFolderId;

    /** Cached metadata, loaded lazily from Drive. */
    private Map<String, TopicMetadata> topicCache;
    /** Drive file ID for topics-metadata.json, resolved lazily. */
    private String metadataFileId;

    public TopicManager(GoogleDriveStorageService storage, String rootFolderId) {
        this.storage = storage;
        this.rootFolderId = rootFolderId;
    }

    // ── Public API ───────────────────────────────────────────────

    /**
     * Creates a new topic with the specified number of partitions.
     * Creates a Drive folder for the topic and one JSON file per partition.
     *
     * @param topicName      the topic name (e.g., "orders")
     * @param partitionCount number of partitions (must be >= 1)
     * @return the created TopicMetadata
     */
    public synchronized TopicMetadata createTopic(String topicName, int partitionCount) throws IOException {
        if (partitionCount < 1) {
            throw new IllegalArgumentException("partitionCount must be >= 1");
        }

        Map<String, TopicMetadata> metadata = loadMetadata();

        if (metadata.containsKey(topicName)) {
            log.warn("Topic '{}' already exists, returning existing metadata", topicName);
            return metadata.get(topicName);
        }

        log.info("Creating topic '{}' with {} partition(s)...", topicName, partitionCount);

        // 1. Create the topic folder
        String folderName = "topic-" + topicName;
        String folderId = storage.createFolder(folderName, rootFolderId);

        // 2. Create partition files inside the topic folder
        TopicMetadata topicMeta = new TopicMetadata(topicName, partitionCount, folderId);
        for (int i = 0; i < partitionCount; i++) {
            String partitionFileName = "partition-" + i + ".json";
            String fileId = storage.createFile(partitionFileName, folderId, "");
            topicMeta.putPartitionFileId(i, fileId);
            log.info("  Created partition file '{}' (id: {})", partitionFileName, fileId);
        }

        // 3. Update the metadata registry
        metadata.put(topicName, topicMeta);
        saveMetadata(metadata);

        log.info("Topic '{}' created successfully", topicName);
        return topicMeta;
    }

    /**
     * Deletes a topic and all its partition data from Drive.
     */
    public synchronized void deleteTopic(String topicName) throws IOException {
        Map<String, TopicMetadata> metadata = loadMetadata();
        TopicMetadata topicMeta = metadata.get(topicName);

        if (topicMeta == null) {
            log.warn("Topic '{}' does not exist, nothing to delete", topicName);
            return;
        }

        // Delete the topic folder (recursively deletes partition files)
        storage.deleteFile(topicMeta.getFolderId());

        // Update registry
        metadata.remove(topicName);
        saveMetadata(metadata);

        log.info("Topic '{}' deleted", topicName);
    }

    /**
     * Returns metadata for a specific topic.
     *
     * @throws IllegalArgumentException if the topic does not exist
     */
    public synchronized TopicMetadata getTopicMetadata(String topicName) throws IOException {
        Map<String, TopicMetadata> metadata = loadMetadata();
        TopicMetadata topicMeta = metadata.get(topicName);
        if (topicMeta == null) {
            throw new IllegalArgumentException("Topic '" + topicName + "' does not exist");
        }
        return topicMeta;
    }

    /**
     * Lists all registered topics.
     */
    public synchronized List<String> listTopics() throws IOException {
        return List.copyOf(loadMetadata().keySet());
    }

    /**
     * Checks if a topic exists.
     */
    public synchronized boolean topicExists(String topicName) throws IOException {
        return loadMetadata().containsKey(topicName);
    }

    /**
     * Forces a reload of the metadata cache from Drive.
     */
    public synchronized void refreshCache() {
        topicCache = null;
        metadataFileId = null;
    }

    // ── Internal ─────────────────────────────────────────────────

    /**
     * Loads the topics-metadata.json from Drive (with local caching).
     */
    private Map<String, TopicMetadata> loadMetadata() throws IOException {
        if (topicCache != null) {
            return topicCache;
        }

        ensureMetadataFileExists();

        String content = storage.readFile(metadataFileId);
        if (content == null || content.isBlank()) {
            topicCache = new HashMap<>();
        } else {
            topicCache = GSON.fromJson(content, METADATA_MAP_TYPE);
            if (topicCache == null) {
                topicCache = new HashMap<>();
            }
        }

        log.debug("Loaded {} topic(s) from metadata registry", topicCache.size());
        return topicCache;
    }

    /**
     * Persists the topic metadata map to Drive.
     */
    private void saveMetadata(Map<String, TopicMetadata> metadata) throws IOException {
        ensureMetadataFileExists();
        String json = GSON.toJson(metadata);
        storage.updateFile(metadataFileId, json);
        topicCache = metadata;
        log.debug("Saved {} topic(s) to metadata registry", metadata.size());
    }

    /**
     * Ensures topics-metadata.json exists in the root folder.
     * Creates it if it doesn't exist yet.
     */
    private void ensureMetadataFileExists() throws IOException {
        if (metadataFileId != null) {
            return;
        }

        metadataFileId = storage.findFileByName(METADATA_FILE, rootFolderId);
        if (metadataFileId == null) {
            log.info("Creating {} in root folder", METADATA_FILE);
            metadataFileId = storage.createFile(METADATA_FILE, rootFolderId, "{}");
        }
    }
}
