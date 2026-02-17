package com.fanout.sink;

import com.fanout.config.AppConfig;
import com.fanout.model.DataRecord;

/**
 * Mock Wide-Column DB Sink — simulates async UPSERT to Cassandra/ScyllaDB.
 * Uses Avro encoding for efficient schema-compatible serialization.
 */
public class WideColumnDbSink extends AbstractMockSink {

    public WideColumnDbSink(AppConfig.SinkConfig config) {
        super("WideColumnDbSink", config);
    }

    @Override
    protected void doSend(DataRecord record, byte[] payload) throws Exception {
        // Cassandra async UPSERT: typically <2ms on local cluster
        simulateLatency(0, 2);
        log.debug("→ DB UPSERT {} bytes to {}.{} [record={}]",
            payload.length, config.getKeyspace(), config.getTable(), record.getId());
    }

    private void simulateLatency(int min, int max) throws InterruptedException {
        if (max > min) {
            Thread.sleep(min + (long)(Math.random() * (max - min)));
        }
    }
}
