package com.fanout.transformation;

/**
 * Factory for creating Transformer instances by format name.
 * Decouples sink configuration from transformer implementation details.
 *
 * Adding a new format requires implementing Transformer and adding one case here.
 */
public class TransformerFactory {

    public static Transformer create(String format) {
        if (format == null) throw new IllegalArgumentException("Format must not be null");

        return switch (format.toUpperCase()) {
            case "JSON"     -> new JsonTransformer();
            case "XML"      -> new XmlTransformer();
            case "PROTOBUF" -> new ProtobufTransformer();
            case "AVRO"     -> new AvroTransformer();
            default -> throw new IllegalArgumentException(
                "Unsupported transformation format: " + format +
                ". Supported formats: JSON, XML, PROTOBUF, AVRO"
            );
        };
    }
}
