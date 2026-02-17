package com.fanout.ingestion;

import com.fanout.model.DataRecord;

import java.io.IOException;
import java.util.Iterator;

/**
 * Strategy interface for reading records from different source formats.
 * Implementations must use streaming/buffered I/O to support files up to 100GB
 * without loading the entire file into memory.
 */
public interface RecordReader extends AutoCloseable {

    /**
     * Returns an iterator over records. Each call to next() reads and parses
     * only the next record from the underlying stream.
     */
    Iterator<DataRecord> iterator();

    /**
     * Returns the source file path for metadata purposes.
     */
    String getSourcePath();

    @Override
    void close() throws IOException;
}
