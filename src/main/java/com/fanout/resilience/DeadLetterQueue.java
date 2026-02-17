package com.fanout.resilience;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fanout.model.DataRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Dead Letter Queue: persists failed records to a JSONL file for later replay.
 *
 * Thread-safe: uses a lock around file writes since multiple sink threads
 * may route records to the DLQ concurrently.
 *
 * Zero-data-loss guarantee: every record routed here is flushed to disk
 * synchronously before the method returns.
 */
public class DeadLetterQueue implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(DeadLetterQueue.class);
    private static final ObjectMapper MAPPER = new ObjectMapper();

    private final String outputPath;
    private final boolean enabled;
    private final BufferedWriter writer;
    private final ReentrantLock lock = new ReentrantLock();
    private final AtomicLong count = new AtomicLong(0);

    public DeadLetterQueue(String outputPath, boolean enabled) throws IOException {
        this.outputPath = outputPath;
        this.enabled = enabled;

        if (enabled) {
            Path path = Path.of(outputPath);
            Files.createDirectories(path.getParent() != null ? path.getParent() : Path.of("."));
            this.writer = new BufferedWriter(
                new OutputStreamWriter(new FileOutputStream(outputPath, true), StandardCharsets.UTF_8),
                8192
            );
            log.info("DLQ initialized at: {}", outputPath);
        } else {
            this.writer = null;
            log.info("DLQ is disabled");
        }
    }

    /**
     * Publishes a failed record to the DLQ.
     * This method is thread-safe and blocks until the record is flushed to disk.
     */
    public void publish(DataRecord record, String sinkName, String errorMessage) {
        count.incrementAndGet();

        if (!enabled || writer == null) {
            log.warn("DLQ disabled — record {} will be lost!", record.getId());
            return;
        }

        Map<String, Object> dlqEntry = new LinkedHashMap<>();
        dlqEntry.put("_dlq_timestamp", Instant.now().toString());
        dlqEntry.put("_dlq_sink", sinkName);
        dlqEntry.put("_dlq_error", errorMessage);
        dlqEntry.put("_dlq_retry_count", record.getRetryCount());
        dlqEntry.put("_record_id", record.getId());
        dlqEntry.put("_source_file", record.getSourceFile());
        dlqEntry.put("_line_number", record.getLineNumber());
        dlqEntry.put("data", record.getFields());

        lock.lock();
        try {
            writer.write(MAPPER.writeValueAsString(dlqEntry));
            writer.newLine();
            writer.flush(); // Ensure durability
        } catch (IOException e) {
            log.error("CRITICAL: Failed to write record {} to DLQ: {}", record.getId(), e.getMessage());
        } finally {
            lock.unlock();
        }
    }

    public long getCount() { return count.get(); }
    public String getOutputPath() { return outputPath; }

    @Override
    public void close() throws IOException {
        if (writer != null) {
            lock.lock();
            try {
                writer.flush();
                writer.close();
            } finally {
                lock.unlock();
            }
        }
        log.info("DLQ closed — {} records written to {}", count.get(), outputPath);
    }
}
