package com.fanout.transformation;

/**
 * Thrown when a record cannot be transformed to the target format.
 */
public class TransformationException extends Exception {

    private final String recordId;

    public TransformationException(String recordId, String message) {
        super(message);
        this.recordId = recordId;
    }

    public TransformationException(String recordId, String message, Throwable cause) {
        super(message, cause);
        this.recordId = recordId;
    }

    public String getRecordId() { return recordId; }
}
