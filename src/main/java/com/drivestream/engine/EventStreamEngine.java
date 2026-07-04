package com.drivestream.engine;

import com.drivestream.consumer.DriveStreamConsumer;
import com.drivestream.model.TopicMetadata;
import com.drivestream.producer.DriveStreamProducer;
import com.drivestream.storage.GoogleDriveConfig;
import com.drivestream.storage.GoogleDriveStorageService;
import com.google.api.services.drive.Drive;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.List;

/**
 * Central orchestrator for the DriveStream event streaming platform.
 *
 * Wires together configuration, storage, topic management, partition
 * management, and offset management. Provides factory methods for
 * creating producers and consumers.
 *
 * <pre>
 * // Example usage:
 * EventStreamEngine engine = new EventStreamEngine();
 * engine.createTopic("orders", 2);
 *
 * DriveStreamProducer producer = engine.createProducer();
 * producer.send("orders", "order-123", "{\"item\":\"laptop\"}");
 *
 * DriveStreamConsumer consumer = engine.createConsumer("analytics");
 * consumer.subscribe("orders");
 * List&lt;Event&gt; events = consumer.poll(100);
 * consumer.commitSync();
 * </pre>
 */
public class EventStreamEngine {

    private static final Logger log = LoggerFactory.getLogger(EventStreamEngine.class);

    private final GoogleDriveConfig config;
    private final GoogleDriveStorageService storage;
    private final TopicManager topicManager;
    private final PartitionManager partitionManager;
    private final OffsetManager offsetManager;

    // ── Construction ─────────────────────────────────────────────

    /**
     * Creates the engine using default configuration (application.properties / env vars).
     */
    public EventStreamEngine() {
        this(new GoogleDriveConfig());
    }

    /**
     * Creates the engine with explicit configuration.
     */
    public EventStreamEngine(GoogleDriveConfig config) {
        this.config = config;

        Drive drive = config.getDriveService();
        this.storage = new GoogleDriveStorageService(drive);
        this.topicManager = new TopicManager(storage, config.getRootFolderId());
        this.partitionManager = new PartitionManager(storage, topicManager);
        this.offsetManager = new OffsetManager(storage, config.getRootFolderId());

        log.info("╔══════════════════════════════════════════════════╗");
        log.info("║        DriveStream Engine Initialized            ║");
        log.info("║  Root Folder: {}  ║", padRight(config.getRootFolderId(), 32));
        log.info("╚══════════════════════════════════════════════════╝");
    }

    // ── Topic Management ─────────────────────────────────────────

    /**
     * Creates a new topic with the specified number of partitions.
     */
    public TopicMetadata createTopic(String topicName, int partitionCount) throws IOException {
        return topicManager.createTopic(topicName, partitionCount);
    }

    /**
     * Creates a new topic with the default partition count.
     */
    public TopicMetadata createTopic(String topicName) throws IOException {
        return topicManager.createTopic(topicName, config.getDefaultPartitions());
    }

    /**
     * Deletes a topic and all its data.
     */
    public void deleteTopic(String topicName) throws IOException {
        topicManager.deleteTopic(topicName);
    }

    /**
     * Lists all registered topics.
     */
    public List<String> listTopics() throws IOException {
        return topicManager.listTopics();
    }

    /**
     * Checks if a topic exists.
     */
    public boolean topicExists(String topicName) throws IOException {
        return topicManager.topicExists(topicName);
    }

    // ── Factory Methods ──────────────────────────────────────────

    /**
     * Creates a new producer bound to this engine.
     */
    public DriveStreamProducer createProducer() {
        return new DriveStreamProducer(topicManager, partitionManager);
    }

    /**
     * Creates a new consumer for the given consumer group.
     *
     * @param groupId the consumer group identifier
     */
    public DriveStreamConsumer createConsumer(String groupId) {
        return new DriveStreamConsumer(groupId, topicManager, partitionManager, offsetManager);
    }

    // ── Accessors for Advanced Usage ─────────────────────────────

    public TopicManager getTopicManager() {
        return topicManager;
    }

    public PartitionManager getPartitionManager() {
        return partitionManager;
    }

    public OffsetManager getOffsetManager() {
        return offsetManager;
    }

    public GoogleDriveConfig getConfig() {
        return config;
    }

    // ── Helpers ──────────────────────────────────────────────────

    private String padRight(String s, int width) {
        if (s == null) s = "";
        if (s.length() >= width) return s.substring(0, width);
        return s + " ".repeat(width - s.length());
    }
}
