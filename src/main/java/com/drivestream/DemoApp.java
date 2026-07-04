package com.drivestream;

import com.drivestream.consumer.DriveStreamConsumer;
import com.drivestream.engine.EventStreamEngine;
import com.drivestream.model.ConsumerOffsets;
import com.drivestream.model.Event;
import com.drivestream.model.TopicMetadata;
import com.drivestream.producer.DriveStreamProducer;

import java.io.IOException;
import java.util.List;
import java.util.Map;

/**
 * End-to-end demo of the DriveStream event streaming platform.
 *
 * This application demonstrates:
 *   1. Topic creation with multiple partitions
 *   2. Producing events with key-based partition routing
 *   3. Consuming events across two independent consumer groups
 *   4. Offset commit and resume behavior
 *   5. Producing additional events and consuming only new ones
 *
 * Prerequisites:
 *   - Google Cloud service account configured (see SETUP_GUIDE.md)
 *   - application.properties updated with folder ID
 */
public class DemoApp {

    // ANSI color codes for terminal output
    private static final String RESET  = "\033[0m";
    private static final String BOLD   = "\033[1m";
    private static final String GREEN  = "\033[32m";
    private static final String CYAN   = "\033[36m";
    private static final String YELLOW = "\033[33m";
    private static final String BLUE   = "\033[34m";
    private static final String PURPLE = "\033[35m";
    private static final String RED    = "\033[31m";
    private static final String DIM    = "\033[2m";

    public static void main(String[] args) {
        printBanner();

        try {
            // ════════════════════════════════════════════════
            // STEP 1: Initialize the engine
            // ════════════════════════════════════════════════
            printStep(1, "Initializing DriveStream Engine");
            EventStreamEngine engine = new EventStreamEngine();
            printSuccess("Engine initialized — connected to Google Drive");

            // ════════════════════════════════════════════════
            // STEP 2: Create a topic
            // ════════════════════════════════════════════════
            printStep(2, "Creating topic 'orders' with 2 partitions");
            TopicMetadata ordersTopic = engine.createTopic("orders", 2);
            printSuccess("Topic created:");
            printDetail("  Name", ordersTopic.getName());
            printDetail("  Partitions", String.valueOf(ordersTopic.getPartitionCount()));
            printDetail("  Folder ID", ordersTopic.getFolderId());
            printDetail("  Partition-0 File", ordersTopic.getPartitionFileId(0));
            printDetail("  Partition-1 File", ordersTopic.getPartitionFileId(1));

            // ════════════════════════════════════════════════
            // STEP 3: Produce 10 events
            // ════════════════════════════════════════════════
            printStep(3, "Producing 10 sample order events");
            DriveStreamProducer producer = engine.createProducer();

            String[][] sampleOrders = {
                {"order-1001", "{\"item\":\"MacBook Pro\",\"qty\":1,\"price\":2499.00}"},
                {"order-1002", "{\"item\":\"Magic Mouse\",\"qty\":2,\"price\":79.00}"},
                {"order-1003", "{\"item\":\"AirPods Pro\",\"qty\":1,\"price\":249.00}"},
                {"order-1004", "{\"item\":\"iPad Air\",\"qty\":1,\"price\":599.00}"},
                {"order-1005", "{\"item\":\"Apple Watch\",\"qty\":1,\"price\":399.00}"},
                {"order-1006", "{\"item\":\"USB-C Cable\",\"qty\":5,\"price\":19.00}"},
                {"order-1007", "{\"item\":\"iPhone 16\",\"qty\":1,\"price\":999.00}"},
                {"order-1008", "{\"item\":\"HomePod Mini\",\"qty\":2,\"price\":99.00}"},
                {"order-1009", "{\"item\":\"Apple TV 4K\",\"qty\":1,\"price\":179.00}"},
                {"order-1010", "{\"item\":\"Studio Display\",\"qty\":1,\"price\":1599.00}"},
            };

            for (String[] order : sampleOrders) {
                String key = order[0];
                String value = order[1];
                Map<String, String> headers = Map.of("source", "demo-app", "version", "1.0");
                long offset = producer.send("orders", key, value, headers);
                System.out.printf("  %s→%s Produced: key=%s%s%s, offset=%s%d%s%n",
                        GREEN, RESET, CYAN, key, RESET, YELLOW, offset, RESET);
            }
            printSuccess("Produced " + producer.getTotalSent() + " events");

            // ════════════════════════════════════════════════
            // STEP 4: Consume with "analytics" group
            // ════════════════════════════════════════════════
            printStep(4, "Consuming events — Consumer Group: 'analytics'");
            DriveStreamConsumer analyticsConsumer = engine.createConsumer("analytics");
            analyticsConsumer.subscribe("orders");

            List<Event> analyticsEvents = analyticsConsumer.poll(100);
            printSuccess("Analytics consumer received " + analyticsEvents.size() + " events:");
            for (Event event : analyticsEvents) {
                System.out.printf("  %s←%s [offset=%s%d%s] key=%s%s%s value=%s%n",
                        BLUE, RESET, YELLOW, event.getOffset(), RESET,
                        CYAN, event.getKey(), RESET,
                        DIM + event.getValue() + RESET);
            }

            // Commit offsets
            analyticsConsumer.commitSync();
            printSuccess("Analytics offsets committed");

            // ════════════════════════════════════════════════
            // STEP 5: Consume with "billing" group
            // ════════════════════════════════════════════════
            printStep(5, "Consuming events — Consumer Group: 'billing'");
            DriveStreamConsumer billingConsumer = engine.createConsumer("billing");
            billingConsumer.subscribe("orders");

            List<Event> billingEvents = billingConsumer.poll(100);
            printSuccess("Billing consumer received " + billingEvents.size() + " events:");
            for (Event event : billingEvents) {
                System.out.printf("  %s←%s [offset=%s%d%s] key=%s%s%s%n",
                        PURPLE, RESET, YELLOW, event.getOffset(), RESET,
                        CYAN, event.getKey(), RESET);
            }

            billingConsumer.commitSync();
            printSuccess("Billing offsets committed");

            // ════════════════════════════════════════════════
            // STEP 6: Re-poll to verify offset tracking
            // ════════════════════════════════════════════════
            printStep(6, "Re-polling analytics consumer (should get 0 new events)");
            List<Event> replayEvents = analyticsConsumer.poll(100);
            if (replayEvents.isEmpty()) {
                printSuccess("Correct! No duplicate events — offset tracking works ✓");
            } else {
                System.out.printf("  %sUnexpected: got %d events%s%n",
                        RED, replayEvents.size(), RESET);
            }

            // ════════════════════════════════════════════════
            // STEP 7: Produce 5 more events, then consume
            // ════════════════════════════════════════════════
            printStep(7, "Producing 5 more events and consuming only new ones");

            String[][] moreOrders = {
                {"order-2001", "{\"item\":\"MacBook Air M4\",\"qty\":1,\"price\":1199.00}"},
                {"order-2002", "{\"item\":\"Magic Keyboard\",\"qty\":1,\"price\":299.00}"},
                {"order-2003", "{\"item\":\"AirTag 4-pack\",\"qty\":2,\"price\":99.00}"},
                {"order-2004", "{\"item\":\"Thunderbolt Cable\",\"qty\":3,\"price\":39.00}"},
                {"order-2005", "{\"item\":\"Vision Pro\",\"qty\":1,\"price\":3499.00}"},
            };

            for (String[] order : moreOrders) {
                producer.send("orders", order[0], order[1]);
            }
            printSuccess("Produced 5 additional events");

            List<Event> newEvents = analyticsConsumer.poll(100);
            printSuccess("Analytics consumer received " + newEvents.size() + " NEW events:");
            for (Event event : newEvents) {
                System.out.printf("  %s←%s [offset=%s%d%s] key=%s%s%s value=%s%n",
                        GREEN, RESET, YELLOW, event.getOffset(), RESET,
                        CYAN, event.getKey(), RESET,
                        DIM + event.getValue() + RESET);
            }
            analyticsConsumer.commitSync();

            // ════════════════════════════════════════════════
            // STEP 8: Show final offset state
            // ════════════════════════════════════════════════
            printStep(8, "Final offset state on Google Drive");
            ConsumerOffsets allOffsets = engine.getOffsetManager().getAllOffsets();
            System.out.println(BOLD + "  Consumer Group Offsets:" + RESET);
            allOffsets.getConsumerGroups().forEach((group, topics) -> {
                System.out.printf("  %s%s%s:%n", PURPLE, group, RESET);
                topics.forEach((topic, partitions) -> {
                    partitions.forEach((partition, offset) -> {
                        System.out.printf("    %s%s%s [partition-%s] → offset %s%d%s%n",
                                CYAN, topic, RESET, partition, YELLOW, offset, RESET);
                    });
                });
            });

            // ════════════════════════════════════════════════
            // STEP 9: Summary
            // ════════════════════════════════════════════════
            printStep(9, "Summary");
            List<String> topics = engine.listTopics();
            System.out.printf("  Topics: %s%s%s%n", CYAN, topics, RESET);
            System.out.printf("  Total produced: %s%d%s events%n", GREEN, producer.getTotalSent(), RESET);
            System.out.printf("  Analytics consumed: %s%d%s events%n", BLUE, analyticsConsumer.getTotalConsumed(), RESET);
            System.out.printf("  Billing consumed: %s%d%s events%n", PURPLE, billingConsumer.getTotalConsumed(), RESET);

            System.out.println();
            System.out.println(BOLD + GREEN + "  ✅ Demo completed successfully!" + RESET);
            System.out.println(DIM + "  Check your Google Drive folder to see the stored files." + RESET);
            System.out.println();

            // Cleanup
            analyticsConsumer.close();
            billingConsumer.close();

        } catch (IOException e) {
            System.err.println(RED + "ERROR: " + e.getMessage() + RESET);
            e.printStackTrace();
            System.exit(1);
        }
    }

    // ── Output Helpers ───────────────────────────────────────────

    private static void printBanner() {
        System.out.println();
        System.out.println(BOLD + CYAN +
                "  ╔══════════════════════════════════════════════════════════╗" + RESET);
        System.out.println(BOLD + CYAN +
                "  ║                                                          ║" + RESET);
        System.out.println(BOLD + CYAN +
                "  ║    ⚡ DriveStream — Event Streaming on Google Drive ⚡    ║" + RESET);
        System.out.println(BOLD + CYAN +
                "  ║                                                          ║" + RESET);
        System.out.println(BOLD + CYAN +
                "  ╚══════════════════════════════════════════════════════════╝" + RESET);
        System.out.println();
    }

    private static void printStep(int num, String description) {
        System.out.println();
        System.out.printf("%s═══ Step %d: %s ═══%s%n", BOLD + YELLOW, num, description, RESET);
    }

    private static void printSuccess(String message) {
        System.out.printf("  %s✓ %s%s%n", GREEN, message, RESET);
    }

    private static void printDetail(String label, String value) {
        System.out.printf("    %s%s:%s %s%s%s%n", DIM, label, RESET, CYAN, value, RESET);
    }
}
