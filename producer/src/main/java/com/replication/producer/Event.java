package com.replication.producer;

import com.fasterxml.jackson.annotation.JsonProperty;

/**
 * Represents a single commit-log event matching the required JSON schema:
 * {
 *   "event_id": "...",
 *   "timestamp": 1724684407,
 *   "op_type": "UPDATE",
 *   "key": "doc:8f7b",
 *   "value": { "status": "archived" }
 * }
 *
 * Jackson maps field names via @JsonProperty annotations so the Java
 * naming convention (camelCase) does not affect the wire format.
 */
public class Event {

    @JsonProperty("event_id")
    private final String eventId;

    @JsonProperty("timestamp")
    private final long timestamp;

    @JsonProperty("op_type")
    private final String opType;

    @JsonProperty("key")
    private final String key;

    @JsonProperty("value")
    private final EventValue value;

    public Event(String eventId, long timestamp, String opType,
                 String key, EventValue value) {
        this.eventId   = eventId;
        this.timestamp = timestamp;
        this.opType    = opType;
        this.key       = key;
        this.value     = value;
    }

    public String     getEventId()   { return eventId; }
    public long       getTimestamp() { return timestamp; }
    public String     getOpType()    { return opType; }
    public String     getKey()       { return key; }
    public EventValue getValue()     { return value; }

    /** Nested value object — maps to {"status": "..."} in JSON. */
    public static class EventValue {
        @JsonProperty("status")
        private final String status;

        public EventValue(String status) { this.status = status; }
        public String getStatus()        { return status; }
    }
}
