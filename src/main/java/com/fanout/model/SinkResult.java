package com.fanout.model;

import java.time.Instant;

/**
 * Represents the outcome of sending a record to a sink.
 */
public class SinkResult {

    public enum Status { SUCCESS, FAILURE, DLQ }

    private final String recordId;
    private final String sinkName;
    private final Status status;
    private final String errorMessage;
    private final Instant completedAt;
    private final long durationMs;

    private SinkResult(Builder builder) {
        this.recordId = builder.recordId;
        this.sinkName = builder.sinkName;
        this.status = builder.status;
        this.errorMessage = builder.errorMessage;
        this.completedAt = Instant.now();
        this.durationMs = builder.durationMs;
    }

    public String getRecordId() { return recordId; }
    public String getSinkName() { return sinkName; }
    public Status getStatus() { return status; }
    public String getErrorMessage() { return errorMessage; }
    public Instant getCompletedAt() { return completedAt; }
    public long getDurationMs() { return durationMs; }
    public boolean isSuccess() { return status == Status.SUCCESS; }

    @Override
    public String toString() {
        return "SinkResult{sink='" + sinkName + "', status=" + status +
               (errorMessage != null ? ", error='" + errorMessage + "'" : "") + "}";
    }

    public static Builder builder(String recordId, String sinkName) {
        return new Builder(recordId, sinkName);
    }

    public static class Builder {
        private final String recordId;
        private final String sinkName;
        private Status status = Status.SUCCESS;
        private String errorMessage;
        private long durationMs;

        public Builder(String recordId, String sinkName) {
            this.recordId = recordId;
            this.sinkName = sinkName;
        }

        public Builder status(Status status) { this.status = status; return this; }
        public Builder error(String msg) { this.errorMessage = msg; return this; }
        public Builder duration(long ms) { this.durationMs = ms; return this; }
        public SinkResult build() { return new SinkResult(this); }
    }
}
