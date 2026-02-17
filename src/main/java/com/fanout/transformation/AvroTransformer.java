package com.fanout.transformation;

import com.fanout.model.DataRecord;
import org.apache.avro.Schema;
import org.apache.avro.SchemaBuilder;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.io.BinaryEncoder;
import org.apache.avro.io.DatumWriter;
import org.apache.avro.io.EncoderFactory;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.Map;

/**
 * Transforms a DataRecord into an Avro binary payload for wide-column DB sinks
 * (Cassandra, DynamoDB, ScyllaDB).
 *
 * Uses a dynamic schema based on a flexible map type to handle arbitrary fields.
 * In production, you would use a pre-defined Avro schema registered with a schema registry.
 */
public class AvroTransformer implements Transformer {

    // Schema: a record containing id, timestamp, and a string map of data fields
    private static final Schema SCHEMA = SchemaBuilder.record("FanOutRecord")
        .namespace("com.fanout")
        .fields()
            .name("id").type().stringType().noDefault()
            .name("ingested_at").type().stringType().noDefault()
            .name("source_file").type().stringType().noDefault()
            .name("data").type().map().values().stringType().noDefault()
        .endRecord();

    private final DatumWriter<GenericRecord> writer = new GenericDatumWriter<>(SCHEMA);

    @Override
    public byte[] transform(DataRecord record) throws TransformationException {
        try {
            GenericRecord avroRecord = new GenericData.Record(SCHEMA);
            avroRecord.put("id", record.getId());
            avroRecord.put("ingested_at", record.getIngestedAt().toString());
            avroRecord.put("source_file",
                record.getSourceFile() != null ? record.getSourceFile() : "");

            // Convert all fields to string for the Avro map
            java.util.Map<String, String> dataMap = new java.util.LinkedHashMap<>();
            for (Map.Entry<String, Object> entry : record.getFields().entrySet()) {
                dataMap.put(entry.getKey(),
                    entry.getValue() != null ? entry.getValue().toString() : "");
            }
            avroRecord.put("data", dataMap);

            ByteArrayOutputStream baos = new ByteArrayOutputStream(512);
            BinaryEncoder encoder = EncoderFactory.get().binaryEncoder(baos, null);
            writer.write(avroRecord, encoder);
            encoder.flush();

            return baos.toByteArray();

        } catch (IOException e) {
            throw new TransformationException(record.getId(),
                "Avro serialization failed: " + e.getMessage(), e);
        }
    }

    /**
     * Returns the Avro schema as a JSON string — useful for schema registry registration.
     */
    public static String getSchemaJson() {
        return SCHEMA.toString(true);
    }

    @Override
    public String getOutputFormat() { return "application/avro"; }

    @Override
    public String getName() { return "AvroTransformer"; }
}
