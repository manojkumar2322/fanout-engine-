package com.fanout.transformation;

import com.fanout.model.DataRecord;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Map;

/**
 * Transforms a DataRecord into a Protobuf-encoded binary payload for gRPC sinks.
 *
 * Since we don't have a pre-compiled .proto schema for arbitrary records, this
 * implementation uses a hand-encoded Protocol Buffers binary format with a
 * well-known field layout:
 *
 *   field 1 (string): record ID
 *   field 2 (string): ingestedAt timestamp
 *   field 3 (string): sourceFile
 *   field 4+ (string): serialized key=value pairs for data fields
 *
 * In production, you would generate Java classes from a .proto file using
 * the protoc compiler and the protobuf-java library.
 */
public class ProtobufTransformer implements Transformer {

    // Protobuf wire types
    private static final int WIRE_TYPE_LENGTH_DELIMITED = 2;

    @Override
    public byte[] transform(DataRecord record) throws TransformationException {
        try {
            ByteArrayOutputStream baos = new ByteArrayOutputStream(512);

            // Field 1: record ID
            writeStringField(baos, 1, record.getId());

            // Field 2: ingestedAt
            writeStringField(baos, 2, record.getIngestedAt().toString());

            // Field 3: sourceFile
            writeStringField(baos, 3,
                record.getSourceFile() != null ? record.getSourceFile() : "");

            // Fields 4+: data key-value pairs encoded as "key=value"
            int fieldNum = 4;
            for (Map.Entry<String, Object> entry : record.getFields().entrySet()) {
                String kv = entry.getKey() + "=" +
                            (entry.getValue() != null ? entry.getValue().toString() : "");
                writeStringField(baos, fieldNum++, kv);
            }

            return baos.toByteArray();

        } catch (IOException e) {
            throw new TransformationException(record.getId(),
                "Protobuf encoding failed: " + e.getMessage(), e);
        }
    }

    /**
     * Writes a length-delimited string field in Protobuf wire format.
     * Tag = (fieldNumber << 3) | wireType
     */
    private static void writeStringField(ByteArrayOutputStream out, int fieldNumber, String value)
            throws IOException {
        byte[] valueBytes = value.getBytes(StandardCharsets.UTF_8);
        int tag = (fieldNumber << 3) | WIRE_TYPE_LENGTH_DELIMITED;
        writeVarint(out, tag);
        writeVarint(out, valueBytes.length);
        out.write(valueBytes);
    }

    /**
     * Encodes a non-negative integer as a Protobuf varint.
     */
    private static void writeVarint(ByteArrayOutputStream out, int value) {
        while ((value & ~0x7F) != 0) {
            out.write((value & 0x7F) | 0x80);
            value >>>= 7;
        }
        out.write(value);
    }

    @Override
    public String getOutputFormat() { return "application/x-protobuf"; }

    @Override
    public String getName() { return "ProtobufTransformer"; }
}
