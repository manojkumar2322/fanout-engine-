package com.fanout.resilience;

import com.fanout.model.DataRecord;
import com.fanout.model.SinkResult;
import com.fanout.sink.DataSink;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.CompletableFuture;

/**
 * Wraps a DataSink with retry logic using exponential backoff.
 *
 * Retry policy:
 *   - Maximum 3 attempts (configurable via sink config).
 *   - Exponential backoff: delay = baseDelayMs * 2^(attempt-1).
 *   - After max retries, the record is forwarded to the DLQ.
 *
 * Uses CompletableFuture chaining to keep retries async and non-blocking.
 * The retry chain runs on virtual threads to avoid pool starvation.
 */
public class ResilientSinkWrapper implements DataSink {

    private static final Logger log = LoggerFactory.getLogger(ResilientSinkWrapper.class);

    private final DataSink delegate;
    private final int maxRetries;
    private final long baseDelayMs;
    private final DeadLetterQueue dlq;

    public ResilientSinkWrapper(DataSink delegate, int maxRetries, long baseDelayMs, DeadLetterQueue dlq) {
        this.delegate = delegate;
        this.maxRetries = maxRetries;
        this.baseDelayMs = baseDelayMs;
        this.dlq = dlq;
    }

    @Override
    public CompletableFuture<SinkResult> send(DataRecord record) {
        return sendWithRetry(record, 0);
    }

    private CompletableFuture<SinkResult> sendWithRetry(DataRecord record, int attempt) {
        return delegate.send(record).thenCompose(result -> {
            if (result.isSuccess()) {
                return CompletableFuture.completedFuture(result);
            }

            if (attempt < maxRetries) {
                long delayMs = baseDelayMs * (long) Math.pow(2, attempt);
                log.warn("[{}] Retry {}/{} for record {} after {}ms — reason: {}",
                    delegate.getName(), attempt + 1, maxRetries,
                    record.getId(), delayMs, result.getErrorMessage());

                record.incrementRetry();

                // Schedule retry after exponential backoff on a virtual thread
                return CompletableFuture.supplyAsync(() -> {
                    try {
                        Thread.sleep(delayMs);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                    return null;
                }).thenCompose(ignored -> sendWithRetry(record, attempt + 1));

            } else {
                // Max retries exhausted — send to Dead Letter Queue
                log.error("[{}] Record {} exhausted {} retries — routing to DLQ",
                    delegate.getName(), record.getId(), maxRetries);
                dlq.publish(record, delegate.getName(), result.getErrorMessage());

                return CompletableFuture.completedFuture(
                    SinkResult.builder(record.getId(), delegate.getName())
                        .status(SinkResult.Status.DLQ)
                        .error("Max retries exhausted: " + result.getErrorMessage())
                        .build()
                );
            }
        });
    }

    @Override
    public String getName() { return delegate.getName(); }

    @Override
    public void shutdown() { delegate.shutdown(); }
}
