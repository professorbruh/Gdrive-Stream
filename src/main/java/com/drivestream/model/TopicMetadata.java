package com.drivestream.model;

import java.time.Instant;
import java.util.HashMap;
import java.util.Map;

/**
 * Metadata for a topic stored in the topics-metadata.json registry on Drive.
 * Tracks the topic name, partition count, creation timestamp, the Drive
 * folder ID for the topic, and file IDs for each partition document.
 */
public class TopicMetadata {

    private String name;
    private int partitionCount;
    private String createdAt;
    private String folderId;

    /**
     * Maps partition index → Google Drive file ID for each partition doc.
     * e.g. { 0: "abc123", 1: "def456" }
     */
    private Map<String, String> partitionFileIds;

    // ── Constructors ─────────────────────────────────────────────

    public TopicMetadata() {
        this.partitionFileIds = new HashMap<>();
    }

    public TopicMetadata(String name, int partitionCount, String folderId) {
        this.name = name;
        this.partitionCount = partitionCount;
        this.createdAt = Instant.now().toString();
        this.folderId = folderId;
        this.partitionFileIds = new HashMap<>();
    }

    // ── Getters & Setters ────────────────────────────────────────

    public String getName() {
        return name;
    }

    public void setName(String name) {
        this.name = name;
    }

    public int getPartitionCount() {
        return partitionCount;
    }

    public void setPartitionCount(int partitionCount) {
        this.partitionCount = partitionCount;
    }

    public String getCreatedAt() {
        return createdAt;
    }

    public void setCreatedAt(String createdAt) {
        this.createdAt = createdAt;
    }

    public String getFolderId() {
        return folderId;
    }

    public void setFolderId(String folderId) {
        this.folderId = folderId;
    }

    public Map<String, String> getPartitionFileIds() {
        return partitionFileIds;
    }

    public void setPartitionFileIds(Map<String, String> partitionFileIds) {
        this.partitionFileIds = partitionFileIds;
    }

    /**
     * Returns the Drive file ID for a specific partition.
     */
    public String getPartitionFileId(int partition) {
        return partitionFileIds.get(String.valueOf(partition));
    }

    /**
     * Registers the Drive file ID for a specific partition.
     */
    public void putPartitionFileId(int partition, String fileId) {
        partitionFileIds.put(String.valueOf(partition), fileId);
    }

    @Override
    public String toString() {
        return "TopicMetadata{" +
                "name='" + name + '\'' +
                ", partitionCount=" + partitionCount +
                ", folderId='" + folderId + '\'' +
                ", createdAt='" + createdAt + '\'' +
                '}';
    }
}
