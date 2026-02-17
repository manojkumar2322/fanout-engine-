package com.fanout.sink;

import com.fanout.config.AppConfig;
import com.fanout.model.DataRecord;

/**
 * Mock gRPC Sink — simulates unary gRPC stream calls.
 * Uses Protobuf binary encoding.
 */
public class GrpcSink extends AbstractMockSink {

    public GrpcSink(AppConfig.SinkConfig config) {
        super("GrpcSink", config);
    }

    @Override
    protected void doSend(DataRecord record, byte[] payload) throws Exception {
        // gRPC typically has lower latency than REST (1–8ms)
        simulateLatency(1, 8);
        log.debug("→ gRPC Unary {} bytes to {}:{} [record={}]",
            payload.length, config.getHost(), config.getPort(), record.getId());
    }

    private void simulateLatency(int min, int max) throws InterruptedException {
        Thread.sleep(min + (long)(Math.random() * (max - min)));
    }
}
