# DriveStream Platform

A lightweight, Kafka-inspired event streaming platform built with Java 21 that
uses **Google Drive** as the persistent storage backend.

Events are stored as structured JSON documents on Google Drive with full
**offset tracking** per consumer group — no local storage, no external
message broker.

## Features

- **Topic management** — create, list, and delete topics with configurable partitions
- **Producers** — publish events with keys, values, and custom headers
- **Consumers** — subscribe to topics, poll for events, and commit offsets
- **Consumer groups** — independent offset tracking per group (like Kafka)
- **Google Drive storage** — all data persisted as JSON files on Drive
- **Partition-based routing** — key-based hashing distributes events across partitions
- **Offset management** — committed offsets stored on Drive for durability

## Quick Start

### 1. Set Up Google Cloud

Follow the detailed instructions in [SETUP_GUIDE.md](SETUP_GUIDE.md) to:
- Create a Google Cloud project
- Enable the Drive API
- Create a service account and download the JSON key
- Share a Drive folder with the service account

### 2. Configure

Edit `src/main/resources/application.properties`:

```properties
drivestream.credentials-path=service-account.json
drivestream.root-folder-id=YOUR_FOLDER_ID
```

### 3. Build & Run

```bash
# Build
mvn clean compile

# Run the demo
mvn exec:java -Dexec.mainClass="com.drivestream.DemoApp"
```

## Architecture

```
Producer A ──┐                              ┌── 📄 partition-0.json
Producer B ──┤── EventStreamEngine ── Drive ─┤── 📄 partition-1.json
Consumer A ──┤      │                        ├── 📄 offsets.json
Consumer B ──┘      └── OffsetManager        └── 📄 topics-metadata.json
```

## Storage Layout on Google Drive

```
📁 drivestream-data/
├── 📄 topics-metadata.json
├── 📁 topic-orders/
│   ├── 📄 partition-0.json
│   └── 📄 partition-1.json
└── 📄 offsets.json
```

## Requirements

- Java 21+
- Maven 3.9+
- Google Cloud service account with Drive API access

## License

MIT
