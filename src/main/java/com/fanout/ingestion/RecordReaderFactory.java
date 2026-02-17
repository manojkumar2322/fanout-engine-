package com.fanout.ingestion;

import com.fanout.config.AppConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;

/**
 * Factory for creating the appropriate RecordReader based on file format configuration.
 * Adding new formats only requires implementing RecordReader and registering here.
 */
public class RecordReaderFactory {

    private static final Logger log = LoggerFactory.getLogger(RecordReaderFactory.class);

    public static RecordReader create(AppConfig.IngestionConfig config) throws IOException {
        String format = config.getFileFormat().toUpperCase();
        String filePath = config.getFilePath();

        log.info("Creating RecordReader for format={} path={}", format, filePath);

        return switch (format) {
            case "CSV"  -> new CsvRecordReader(filePath);
            case "JSONL", "JSON" -> new JsonlRecordReader(filePath);
            default -> throw new IllegalArgumentException(
                "Unsupported file format: " + format + ". Supported: CSV, JSONL"
            );
        };
    }
}
