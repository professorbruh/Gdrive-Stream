package com.drivestream.model;

import java.util.HashMap;
import java.util.Map;

/**
 * Holds the consumer offset state for all consumer groups.
 * This is the in-memory representation of the offsets.json file on Drive.
 *
 * Structure:
 *   consumerGroups → groupId → topicName → partitionIndex → committedOffset
 *
 * Example JSON:
 * {
 *   "consumerGroups": {
 *     "analytics": {
 *       "orders": { "0": 5, "1": 3 }
 *     },
 *     "billing": {
 *       "orders": { "0": 2 }
 *     }
 *   }
 * }
 */
public class ConsumerOffsets {

    private Map<String, Map<String, Map<String, Long>>> consumerGroups;

    public ConsumerOffsets() {
        this.consumerGroups = new HashMap<>();
    }

    public Map<String, Map<String, Map<String, Long>>> getConsumerGroups() {
        return consumerGroups;
    }

    public void setConsumerGroups(Map<String, Map<String, Map<String, Long>>> consumerGroups) {
        this.consumerGroups = consumerGroups;
    }

    /**
     * Gets the committed offset for a specific consumer group, topic, and partition.
     *
     * @return the committed offset, or -1 if no offset has been committed
     */
    public long getOffset(String groupId, String topic, int partition) {
        return consumerGroups
                .getOrDefault(groupId, Map.of())
                .getOrDefault(topic, Map.of())
                .getOrDefault(String.valueOf(partition), -1L);
    }

    /**
     * Sets the committed offset for a specific consumer group, topic, and partition.
     */
    public void setOffset(String groupId, String topic, int partition, long offset) {
        consumerGroups
                .computeIfAbsent(groupId, k -> new HashMap<>())
                .computeIfAbsent(topic, k -> new HashMap<>())
                .put(String.valueOf(partition), offset);
    }

    /**
     * Resets all offsets for a consumer group on a specific topic.
     */
    public void resetOffsets(String groupId, String topic) {
        Map<String, Map<String, Long>> groupOffsets = consumerGroups.get(groupId);
        if (groupOffsets != null) {
            groupOffsets.remove(topic);
        }
    }

    @Override
    public String toString() {
        return "ConsumerOffsets{" + consumerGroups + '}';
    }
}
