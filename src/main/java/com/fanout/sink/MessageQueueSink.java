package com.fanout.sink;

import com.fanout.config.AppConfig;
import com.fanout.model.DataRecord;

/**
 * Mock Message Queue Sink — simulates publishing to a Kafka/RabbitMQ topic.
 * Uses XML transformation (legacy MQ format).
 */
public class MessageQueueSink extends AbstractMockSink {

    public MessageQueueSink(AppConfig.SinkConfig config) {
        super("MessageQueueSink", config);
    }

    @Override
    protected void doSend(DataRecord record, byte[] payload) throws Exception {
        // Kafka producer typically 1–5ms with async acks
        simulateLatency(1, 5);
        log.debug("→ MQ Publish {} bytes to topic '{}' [record={}]",
            payload.length, config.getTopic(), record.getId());
    }

    private void simulateLatency(int min, int max) throws InterruptedException {
        Thread.sleep(min + (long)(Math.random() * (max - min)));
    }
}
