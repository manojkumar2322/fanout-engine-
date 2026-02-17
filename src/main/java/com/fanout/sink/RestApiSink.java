package com.fanout.sink;

import com.fanout.config.AppConfig;
import com.fanout.model.DataRecord;

/**
 * Mock REST API Sink — simulates HTTP/2 POST requests.
 * Uses JSON transformation.
 */
public class RestApiSink extends AbstractMockSink {

    public RestApiSink(AppConfig.SinkConfig config) {
        super("RestApiSink", config);
    }

    @Override
    protected void doSend(DataRecord record, byte[] payload) throws Exception {
        // Simulate HTTP/2 POST latency (2–15ms)
        simulateNetworkLatency(2, 15);
        log.debug("→ REST POST {} bytes to {} [record={}]",
            payload.length, config.getEndpoint(), record.getId());
    }

    private void simulateNetworkLatency(int minMs, int maxMs) throws InterruptedException {
        long delay = minMs + (long)(Math.random() * (maxMs - minMs));
        Thread.sleep(delay);
    }
}
