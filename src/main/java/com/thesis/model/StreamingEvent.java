package com.thesis.model;

/**
 * A unified streaming event POJO used across all data sources
 * for the continual observation pipeline.
 *
 * In the paper's model, each event in the stream at time step t is a tuple (item, user).
 * - userId: identifies the contributing user 
 * - itemId: identifies the item 
 * - timestamp: event time in milliseconds since epoch
 */
public class StreamingEvent implements java.io.Serializable {

    private static final long serialVersionUID = 2L;

    /** The user who generated this event (maps to "user" in the paper) */
    public String userId;

    /** The item associated with this event (maps to "item" in the paper) */
    public String itemId;

    /** Event timestamp in epoch milliseconds */
    public long timestamp;

    /** Optional: extra payload (rating, protocol, etc.) */
    public String payload;

    /** Producer wall-clock send timestamp in epoch millis (debug/fallback). */
    public long emitTs;

    /** Kafka broker append timestamp in epoch millis (used for end-to-end latency). */
    public long kafkaArrivalTs;

    /** Wall-clock millis when the Kafka deserializer finished producing this event. */
    public long ingestWallMs;

    /** Per-run monotonic sequence number assigned at deserialization time. */
    public long seqNo;

    public StreamingEvent() {} // Required for Flink serialization

    public StreamingEvent(String userId, String itemId, long timestamp) {
        this.userId = userId;
        this.itemId = itemId;
        this.timestamp = timestamp;
    }

    public StreamingEvent(String userId, String itemId, long timestamp, String payload) {
        this.userId = userId;
        this.itemId = itemId;
        this.timestamp = timestamp;
        this.payload = payload;
    }

    @Override
    public String toString() {
        return "StreamingEvent{" +
                "userId='" + userId + '\'' +
                ", itemId='" + itemId + '\'' +
                ", timestamp=" + timestamp +
                ", emitTs=" + emitTs +
                ", kafkaArrivalTs=" + kafkaArrivalTs +
                ", ingestWallMs=" + ingestWallMs +
                ", seqNo=" + seqNo +
                (payload != null ? ", payload='" + payload + '\'' : "") +
                '}';
    }  
}