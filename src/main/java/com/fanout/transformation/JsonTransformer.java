package com.fanout.transformation;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.fanout.model.DataRecord;

import java.io.IOException;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Transforms a DataRecord into a JSON payload suitable for REST API ingestion.
 * Enriches with metadata fields: _id, _ingestedAt, _source.
 */
public class JsonTransformer implements Transformer {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    @Override
    public byte[] transform(DataRecord record) throws TransformationException {
        try {
            Map<String, Object> output = new LinkedHashMap<>();
            // Metadata envelope
            output.put("_id", record.getId());
            output.put("_ingestedAt", record.getIngestedAt().toString());
            output.put("_source", record.getSourceFile());
            // Data payload
            output.put("data", record.getFields());

            return MAPPER.writeValueAsBytes(output);
        } catch (IOException e) {
            throw new TransformationException(record.getId(),
                "JSON serialization failed: " + e.getMessage(), e);
        }
    }

    @Override
    public String getOutputFormat() { return "application/json"; }

    @Override
    public String getName() { return "JsonTransformer"; }
}
