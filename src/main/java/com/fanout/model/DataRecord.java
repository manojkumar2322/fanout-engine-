package com.fanout.model;

import com.fasterxml.jackson.annotation.JsonAnyGetter;
import com.fasterxml.jackson.annotation.JsonAnySetter;
import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

/**
 * Represents a single record flowing through the fan-out engine.
 * Uses a flexible schema via dynamic fields to support arbitrary source formats.
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public class DataRecord {

    private final String id;
    private final Instant ingestedAt;
    private final Map<String, Object> fields;
    private int retryCount;
    private String sourceFile;
    private long lineNumber;

    public DataRecord() {
        this.id = UUID.randomUUID().toString();
        this.ingestedAt = Instant.now();
        this.fields = new HashMap<>();
        this.retryCount = 0;
    }

    public DataRecord(Map<String, Object> fields) {
        this();
        this.fields.putAll(fields);
    }

    public String getId() { return id; }
    public Instant getIngestedAt() { return ingestedAt; }
    public int getRetryCount() { return retryCount; }
    public void incrementRetry() { this.retryCount++; }
    public String getSourceFile() { return sourceFile; }
    public void setSourceFile(String sourceFile) { this.sourceFile = sourceFile; }
    public long getLineNumber() { return lineNumber; }
    public void setLineNumber(long lineNumber) { this.lineNumber = lineNumber; }

    @JsonAnyGetter
    public Map<String, Object> getFields() { return fields; }

    @JsonAnySetter
    public void setField(String name, Object value) { fields.put(name, value); }

    public Object getField(String name) { return fields.get(name); }

    @Override
    public String toString() {
        return "DataRecord{id='" + id + "', fields=" + fields + ", retryCount=" + retryCount + "}";
    }
}
