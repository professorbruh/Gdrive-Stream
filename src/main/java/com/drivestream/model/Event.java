package com.drivestream.model;

import java.time.Instant;
import java.util.HashMap;
import java.util.Map;

/**
 * Represents a single event in the DriveStream platform.
 * Each event has an offset (position within its partition), a key for
 * partition routing, a value (payload), a timestamp, and optional headers.
 */
public class Event {

    private long offset;
    private String key;
    private String value;
    private String timestamp;
    private Map<String, String> headers;

    // ── Constructors ─────────────────────────────────────────────

    public Event() {
        this.headers = new HashMap<>();
    }

    public Event(long offset, String key, String value, Instant timestamp, Map<String, String> headers) {
        this.offset = offset;
        this.key = key;
        this.value = value;
        this.timestamp = timestamp.toString();
        this.headers = headers != null ? new HashMap<>(headers) : new HashMap<>();
    }

    /**
     * Creates an event without an assigned offset (offset will be set
     * by the PartitionManager when the event is appended).
     */
    public static Event of(String key, String value) {
        return new Event(-1, key, value, Instant.now(), null);
    }

    /**
     * Creates an event with custom headers and no assigned offset.
     */
    public static Event of(String key, String value, Map<String, String> headers) {
        return new Event(-1, key, value, Instant.now(), headers);
    }

    // ── Getters & Setters ────────────────────────────────────────

    public long getOffset() {
        return offset;
    }

    public void setOffset(long offset) {
        this.offset = offset;
    }

    public String getKey() {
        return key;
    }

    public void setKey(String key) {
        this.key = key;
    }

    public String getValue() {
        return value;
    }

    public void setValue(String value) {
        this.value = value;
    }

    public String getTimestamp() {
        return timestamp;
    }

    public void setTimestamp(String timestamp) {
        this.timestamp = timestamp;
    }

    public Instant getTimestampAsInstant() {
        return Instant.parse(this.timestamp);
    }

    public Map<String, String> getHeaders() {
        return headers;
    }

    public void setHeaders(Map<String, String> headers) {
        this.headers = headers;
    }

    // ── Display ──────────────────────────────────────────────────

    @Override
    public String toString() {
        return "Event{" +
                "offset=" + offset +
                ", key='" + key + '\'' +
                ", value='" + value + '\'' +
                ", timestamp='" + timestamp + '\'' +
                ", headers=" + headers +
                '}';
    }
}
