package com.fanout.transformation;

import com.fanout.model.DataRecord;

/**
 * Strategy interface for transforming a DataRecord into a sink-specific payload.
 *
 * Each implementation encapsulates one target format (JSON, Protobuf, XML, Avro).
 * New formats are added by implementing this interface — the orchestrator is unchanged.
 */
public interface Transformer {

    /**
     * Transforms a DataRecord into the byte payload for this sink's protocol.
     *
     * @param record the source record
     * @return serialized bytes ready for transmission
     * @throws TransformationException if the record cannot be transformed
     */
    byte[] transform(DataRecord record) throws TransformationException;

    /**
     * Returns the MIME/content type of the output (for logging and metadata).
     */
    String getOutputFormat();

    /**
     * Human-readable name for this transformer.
     */
    String getName();
}
