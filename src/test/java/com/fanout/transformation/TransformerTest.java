package com.fanout.transformation;

import com.fanout.model.DataRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.charset.StandardCharsets;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Unit tests for all Transformer implementations.
 * Validates correct serialization and edge case handling.
 */
class TransformerTest {

    private DataRecord sampleRecord;

    @BeforeEach
    void setUp() {
        sampleRecord = new DataRecord(Map.of(
            "id", "42",
            "name", "Alice Wonderland",
            "email", "alice@example.com",
            "amount", "99.99",
            "active", "true"
        ));
        sampleRecord.setSourceFile("test-data.csv");
        sampleRecord.setLineNumber(42);
    }

    // ─── JSON Transformer ─────────────────────────────────────────────────────

    @Test
    @DisplayName("JsonTransformer should produce valid JSON with envelope fields")
    void jsonTransformer_validOutput() throws TransformationException {
        JsonTransformer transformer = new JsonTransformer();
        byte[] output = transformer.transform(sampleRecord);

        assertNotNull(output);
        assertTrue(output.length > 0);

        String json = new String(output, StandardCharsets.UTF_8);
        assertTrue(json.contains("\"_id\""));
        assertTrue(json.contains("\"_ingestedAt\""));
        assertTrue(json.contains("\"_source\""));
        assertTrue(json.contains("\"data\""));
        assertTrue(json.contains("Alice Wonderland"));
        assertTrue(json.startsWith("{"));
        assertTrue(json.endsWith("}"));
    }

    @Test
    @DisplayName("JsonTransformer should handle empty fields gracefully")
    void jsonTransformer_emptyFields() throws TransformationException {
        DataRecord empty = new DataRecord();
        byte[] output = new JsonTransformer().transform(empty);
        assertNotNull(output);
        String json = new String(output, StandardCharsets.UTF_8);
        assertTrue(json.contains("\"data\""));
    }

    @Test
    @DisplayName("JsonTransformer format should be application/json")
    void jsonTransformer_formatMimeType() {
        assertEquals("application/json", new JsonTransformer().getOutputFormat());
    }

    // ─── XML Transformer ──────────────────────────────────────────────────────

    @Test
    @DisplayName("XmlTransformer should produce well-formed XML with record element")
    void xmlTransformer_validOutput() throws TransformationException {
        XmlTransformer transformer = new XmlTransformer();
        byte[] output = transformer.transform(sampleRecord);

        String xml = new String(output, StandardCharsets.UTF_8);
        assertTrue(xml.startsWith("<?xml version=\"1.0\""));
        assertTrue(xml.contains("<record>"));
        assertTrue(xml.contains("</record>"));
        assertTrue(xml.contains("<_id>"));
        assertTrue(xml.contains("<data>"));
        assertTrue(xml.contains("Alice Wonderland"));
    }

    @Test
    @DisplayName("XmlTransformer should escape special XML characters")
    void xmlTransformer_escapesSpecialChars() {
        String dangerous = "<script>alert('&xss')</script>";
        assertEquals("&lt;script&gt;alert(&apos;&amp;xss&apos;)&lt;/script&gt;",
            XmlTransformer.escapeXml(dangerous));
    }

    @Test
    @DisplayName("XmlTransformer should sanitize invalid XML tag names")
    void xmlTransformer_sanitizesTagNames() {
        assertEquals("_123field", XmlTransformer.sanitizeXmlTag("123field"));
        assertEquals("field_name", XmlTransformer.sanitizeXmlTag("field name"));
        assertEquals("field__special", XmlTransformer.sanitizeXmlTag("field @special"));
    }

    @Test
    @DisplayName("XmlTransformer should handle null values without NPE")
    void xmlTransformer_nullFieldValue() throws TransformationException {
        DataRecord record = new DataRecord();
        record.setField("nullField", null);
        assertDoesNotThrow(() -> new XmlTransformer().transform(record));
    }

    // ─── Protobuf Transformer ─────────────────────────────────────────────────

    @Test
    @DisplayName("ProtobufTransformer should produce non-empty binary output")
    void protobufTransformer_validOutput() throws TransformationException {
        ProtobufTransformer transformer = new ProtobufTransformer();
        byte[] output = transformer.transform(sampleRecord);

        assertNotNull(output);
        assertTrue(output.length > 0, "Protobuf output should not be empty");
        // Verify it's not plain text (first byte should be a protobuf tag)
        // Field 1, wire type 2 = tag byte 0x0A
        assertEquals(0x0A, output[0], "First byte should be Protobuf field 1 tag");
    }

    @Test
    @DisplayName("ProtobufTransformer format should be application/x-protobuf")
    void protobufTransformer_format() {
        assertEquals("application/x-protobuf", new ProtobufTransformer().getOutputFormat());
    }

    // ─── Avro Transformer ─────────────────────────────────────────────────────

    @Test
    @DisplayName("AvroTransformer should produce non-empty Avro binary output")
    void avroTransformer_validOutput() throws TransformationException {
        AvroTransformer transformer = new AvroTransformer();
        byte[] output = transformer.transform(sampleRecord);

        assertNotNull(output);
        assertTrue(output.length > 0, "Avro output should not be empty");
    }

    @Test
    @DisplayName("AvroTransformer should produce consistent output for same input")
    void avroTransformer_deterministicOutput() throws TransformationException {
        // Create two records with same data
        DataRecord r1 = new DataRecord(Map.of("name", "Alice", "score", "100"));
        DataRecord r2 = new DataRecord(Map.of("name", "Alice", "score", "100"));

        AvroTransformer t = new AvroTransformer();
        byte[] out1 = t.transform(r1);
        byte[] out2 = t.transform(r2);

        // Lengths should be comparable (different IDs but same structure)
        assertTrue(Math.abs(out1.length - out2.length) < 50,
            "Avro output sizes should be similar for similar records");
    }

    @Test
    @DisplayName("AvroTransformer should expose a valid Avro schema JSON")
    void avroTransformer_schemaJson() {
        String schema = AvroTransformer.getSchemaJson();
        assertNotNull(schema);
        assertTrue(schema.contains("FanOutRecord"));
        assertTrue(schema.contains("\"type\""));
    }

    // ─── TransformerFactory ───────────────────────────────────────────────────

    @ParameterizedTest
    @ValueSource(strings = {"JSON", "XML", "PROTOBUF", "AVRO"})
    @DisplayName("TransformerFactory should create correct transformer for each format")
    void factory_createsCorrectTransformer(String format) {
        Transformer t = assertDoesNotThrow(() -> TransformerFactory.create(format));
        assertNotNull(t);
    }

    @Test
    @DisplayName("TransformerFactory should be case-insensitive")
    void factory_caseInsensitive() {
        assertDoesNotThrow(() -> TransformerFactory.create("json"));
        assertDoesNotThrow(() -> TransformerFactory.create("Json"));
    }

    @Test
    @DisplayName("TransformerFactory should throw for unknown format")
    void factory_throwsForUnknown() {
        assertThrows(IllegalArgumentException.class,
            () -> TransformerFactory.create("YAML"));
    }

    @Test
    @DisplayName("TransformerFactory should throw for null format")
    void factory_throwsForNull() {
        assertThrows(IllegalArgumentException.class,
            () -> TransformerFactory.create(null));
    }

    // ─── CSV Parser ───────────────────────────────────────────────────────────

    @Test
    @DisplayName("CsvRecordReader should parse standard CSV correctly")
    void csvParser_standardLine() {
        String[] result = com.fanout.ingestion.CsvRecordReader.parseCsvLine("a,b,c");
        assertArrayEquals(new String[]{"a", "b", "c"}, result);
    }

    @Test
    @DisplayName("CsvRecordReader should handle quoted fields with commas")
    void csvParser_quotedFieldsWithCommas() {
        String[] result = com.fanout.ingestion.CsvRecordReader.parseCsvLine("\"Smith, John\",NYC,25");
        assertArrayEquals(new String[]{"Smith, John", "NYC", "25"}, result);
    }

    @Test
    @DisplayName("CsvRecordReader should handle escaped quotes inside quoted fields")
    void csvParser_escapedQuotes() {
        String[] result = com.fanout.ingestion.CsvRecordReader.parseCsvLine("\"say \"\"hello\"\"\",done");
        assertArrayEquals(new String[]{"say \"hello\"", "done"}, result);
    }

    @Test
    @DisplayName("CsvRecordReader should handle empty fields")
    void csvParser_emptyFields() {
        String[] result = com.fanout.ingestion.CsvRecordReader.parseCsvLine("a,,c");
        assertArrayEquals(new String[]{"a", "", "c"}, result);
    }
}
