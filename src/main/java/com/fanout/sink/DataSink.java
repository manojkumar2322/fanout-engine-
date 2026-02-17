package com.fanout.sink;

import com.fanout.model.DataRecord;
import com.fanout.model.SinkResult;

import java.util.concurrent.CompletableFuture;

/**
 * Strategy interface for all data sinks.
 *
 * Each sink is responsible for:
 *  1. Transforming the record (via its configured Transformer).
 *  2. Applying rate limiting before dispatch.
 *  3. Sending the payload to the downstream system (mock).
 *  4. Returning a CompletableFuture<SinkResult> for async fan-out.
 *
 * Extensibility: add a 5th sink by implementing this interface — the
 * FanOutOrchestrator discovers sinks via a registered list and requires
 * no modification.
 */
public interface DataSink {

    /**
     * Asynchronously sends a record to this sink.
     * The returned future completes with either SUCCESS or FAILURE.
     * Retry logic is handled by the caller (ResilientSinkWrapper).
     */
    CompletableFuture<SinkResult> send(DataRecord record);

    /**
     * Unique name for this sink, used in metrics and logging.
     */
    String getName();

    /**
     * Gracefully shuts down the sink's resources (thread pools, connections).
     */
    void shutdown();
}
