package com.fanout.ingestion;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.fanout.model.DataRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.*;
import java.nio.charset.StandardCharsets;
import java.util.Iterator;
import java.util.Map;
import java.util.NoSuchElementException;

/**
 * Streaming JSON Lines (JSONL) reader — one JSON object per line.
 * Memory footprint is O(1) per record.
 */
public class JsonlRecordReader implements RecordReader {

    private static final Logger log = LoggerFactory.getLogger(JsonlRecordReader.class);
    private static final ObjectMapper MAPPER = new ObjectMapper();

    private final String sourcePath;
    private final BufferedReader reader;

    public JsonlRecordReader(String filePath) throws IOException {
        this.sourcePath = filePath;
        this.reader = new BufferedReader(
            new InputStreamReader(new FileInputStream(filePath), StandardCharsets.UTF_8),
            65536
        );
        log.info("JSONL reader initialized for: {}", filePath);
    }

    @Override
    public Iterator<DataRecord> iterator() {
        return new JsonlIterator();
    }

    @Override
    public String getSourcePath() { return sourcePath; }

    @Override
    public void close() throws IOException { reader.close(); }

    private class JsonlIterator implements Iterator<DataRecord> {
        private String nextLine;
        private long lineNumber = 0;
        private boolean exhausted = false;

        JsonlIterator() { advance(); }

        private void advance() {
            if (exhausted) return;
            try {
                // Skip blank lines
                do {
                    nextLine = reader.readLine();
                    lineNumber++;
                } while (nextLine != null && nextLine.trim().isEmpty());

                if (nextLine == null) exhausted = true;
            } catch (IOException e) {
                log.error("Error reading JSONL line {}: {}", lineNumber, e.getMessage());
                exhausted = true;
            }
        }

        @Override
        public boolean hasNext() { return !exhausted && nextLine != null; }

        @Override
        @SuppressWarnings("unchecked")
        public DataRecord next() {
            if (!hasNext()) throw new NoSuchElementException();
            String line = nextLine;
            long ln = lineNumber;
            advance();

            try {
                Map<String, Object> fields = MAPPER.readValue(line, Map.class);
                DataRecord record = new DataRecord(fields);
                record.setSourceFile(sourcePath);
                record.setLineNumber(ln);
                return record;
            } catch (IOException e) {
                log.warn("Failed to parse JSON at line {}: {} — skipping", ln, e.getMessage());
                // Return an error-marked record rather than skipping silently
                DataRecord errorRecord = new DataRecord();
                errorRecord.setSourceFile(sourcePath);
                errorRecord.setLineNumber(ln);
                errorRecord.setField("_parseError", e.getMessage());
                errorRecord.setField("_rawLine", line);
                return errorRecord;
            }
        }
    }
}
