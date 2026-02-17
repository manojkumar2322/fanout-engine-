package com.fanout.transformation;

import com.fanout.model.DataRecord;

import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.Map;

/**
 * Transforms a DataRecord into an XML payload for legacy message queues.
 * Uses manual XML building for zero-dependency performance in the hot path.
 * Escapes all special characters to produce well-formed XML.
 */
public class XmlTransformer implements Transformer {

    @Override
    public byte[] transform(DataRecord record) throws TransformationException {
        try {
            ByteArrayOutputStream baos = new ByteArrayOutputStream(512);
            StringBuilder sb = new StringBuilder(512);

            sb.append("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n");
            sb.append("<record>\n");
            sb.append("  <_id>").append(escapeXml(record.getId())).append("</_id>\n");
            sb.append("  <_ingestedAt>").append(escapeXml(record.getIngestedAt().toString())).append("</_ingestedAt>\n");
            sb.append("  <_source>").append(escapeXml(record.getSourceFile())).append("</_source>\n");
            sb.append("  <data>\n");

            for (Map.Entry<String, Object> entry : record.getFields().entrySet()) {
                String tag = sanitizeXmlTag(entry.getKey());
                String value = entry.getValue() != null ? escapeXml(entry.getValue().toString()) : "";
                sb.append("    <").append(tag).append(">")
                  .append(value)
                  .append("</").append(tag).append(">\n");
            }

            sb.append("  </data>\n");
            sb.append("</record>");

            return sb.toString().getBytes(StandardCharsets.UTF_8);

        } catch (Exception e) {
            throw new TransformationException(record.getId(),
                "XML serialization failed: " + e.getMessage(), e);
        }
    }

    /**
     * Escapes XML special characters in text content.
     */
    static String escapeXml(String input) {
        if (input == null) return "";
        StringBuilder sb = new StringBuilder(input.length() + 16);
        for (char c : input.toCharArray()) {
            switch (c) {
                case '&'  -> sb.append("&amp;");
                case '<'  -> sb.append("&lt;");
                case '>'  -> sb.append("&gt;");
                case '"'  -> sb.append("&quot;");
                case '\'' -> sb.append("&apos;");
                default   -> sb.append(c);
            }
        }
        return sb.toString();
    }

    /**
     * Converts field names to valid XML element names.
     * Replaces spaces and invalid chars with underscores, prefixes numeric starts.
     */
    static String sanitizeXmlTag(String name) {
        if (name == null || name.isEmpty()) return "_field";
        String sanitized = name.replaceAll("[^a-zA-Z0-9_\\-.]", "_");
        if (Character.isDigit(sanitized.charAt(0))) {
            sanitized = "_" + sanitized;
        }
        return sanitized;
    }

    @Override
    public String getOutputFormat() { return "application/xml"; }

    @Override
    public String getName() { return "XmlTransformer"; }
}
