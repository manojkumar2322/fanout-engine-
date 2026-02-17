package com.fanout.ingestion;

import com.fanout.model.DataRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.*;
import java.nio.charset.StandardCharsets;
import java.util.Iterator;
import java.util.NoSuchElementException;

/**
 * Streaming CSV reader that processes files line-by-line.
 * Memory footprint is O(1) — only one line is held in memory at a time,
 * making it safe to use with -Xmx512m on 100GB+ files.
 */
public class CsvRecordReader implements RecordReader {

    private static final Logger log = LoggerFactory.getLogger(CsvRecordReader.class);

    private final String sourcePath;
    private final BufferedReader reader;
    private String[] headers;

    public CsvRecordReader(String filePath) throws IOException {
        this.sourcePath = filePath;
        // Use 64KB buffer for efficient large-file I/O
        this.reader = new BufferedReader(
            new InputStreamReader(new FileInputStream(filePath), StandardCharsets.UTF_8),
            65536
        );
        // Read and parse header row
        String headerLine = reader.readLine();
        if (headerLine == null) {
            throw new IOException("CSV file is empty: " + filePath);
        }
        this.headers = parseCsvLine(headerLine);
        log.info("CSV reader initialized with {} columns: {}", headers.length, String.join(", ", headers));
    }

    @Override
    public Iterator<DataRecord> iterator() {
        return new CsvIterator();
    }

    @Override
    public String getSourcePath() {
        return sourcePath;
    }

    @Override
    public void close() throws IOException {
        reader.close();
    }

    private class CsvIterator implements Iterator<DataRecord> {
        private String nextLine;
        private long lineNumber = 1; // 1-based (header is line 1)
        private boolean exhausted = false;

        CsvIterator() {
            advance();
        }

        private void advance() {
            if (exhausted) return;
            try {
                nextLine = reader.readLine();
                if (nextLine == null) {
                    exhausted = true;
                }
            } catch (IOException e) {
                log.error("Error reading CSV line {}: {}", lineNumber, e.getMessage());
                exhausted = true;
            }
        }

        @Override
        public boolean hasNext() {
            return !exhausted && nextLine != null;
        }

        @Override
        public DataRecord next() {
            if (!hasNext()) throw new NoSuchElementException();
            lineNumber++;
            String line = nextLine;
            advance();

            DataRecord record = new DataRecord();
            record.setSourceFile(sourcePath);
            record.setLineNumber(lineNumber);

            String[] values = parseCsvLine(line);
            for (int i = 0; i < headers.length; i++) {
                String value = (i < values.length) ? values[i].trim() : "";
                record.setField(headers[i], value);
            }
            return record;
        }
    }

    /**
     * RFC 4180-compliant CSV line parser with quoted field support.
     * Does not use external libraries to minimize allocations in the hot path.
     */
    static String[] parseCsvLine(String line) {
        if (line == null || line.isEmpty()) return new String[0];

        java.util.List<String> fields = new java.util.ArrayList<>();
        StringBuilder sb = new StringBuilder();
        boolean inQuotes = false;
        int len = line.length();

        for (int i = 0; i < len; i++) {
            char c = line.charAt(i);

            if (inQuotes) {
                if (c == '"') {
                    if (i + 1 < len && line.charAt(i + 1) == '"') {
                        // Escaped quote
                        sb.append('"');
                        i++;
                    } else {
                        inQuotes = false;
                    }
                } else {
                    sb.append(c);
                }
            } else {
                if (c == '"') {
                    inQuotes = true;
                } else if (c == ',') {
                    fields.add(sb.toString());
                    sb.setLength(0);
                } else {
                    sb.append(c);
                }
            }
        }
        fields.add(sb.toString());
        return fields.toArray(new String[0]);
    }
}
