package com.fanout.sink;

import com.fanout.config.AppConfig;
import com.fanout.model.DataRecord;
import com.fanout.model.SinkResult;
import com.fanout.transformation.Transformer;
import com.fanout.transformation.TransformerFactory;
import com.fanout.transformation.TransformationException;
import com.google.common.util.concurrent.RateLimiter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.*;

/**
 * Abstract base for all mock sinks.
 *
 * Provides:
 *  - Token-bucket rate limiting via Guava's RateLimiter (thread-safe, handles bursts).
 *  - A dedicated virtual-thread ExecutorService per sink for parallel dispatch.
 *  - Transformation delegation to the configured Transformer strategy.
 *  - Simulated latency to mimic real network I/O.
 *
 * Subclasses implement only doSend() — the actual mock I/O operation.
 */
public abstract class AbstractMockSink implements DataSink {

    protected final Logger log = LoggerFactory.getLogger(getClass());

    protected final String name;
    protected final AppConfig.SinkConfig config;
    protected final Transformer transformer;
    protected final RateLimiter rateLimiter;
    protected final ExecutorService executor;

    // Simulated failure rate for testing resilience (5%)
    private static final double SIMULATED_FAILURE_RATE = 0.05;
    private final java.util.Random random = new java.util.Random();

    protected AbstractMockSink(String name, AppConfig.SinkConfig config) {
        this.name = name;
        this.config = config;
        this.transformer = TransformerFactory.create(config.getFormat());
        this.rateLimiter = RateLimiter.create(config.getRateLimitPerSecond());

        // Use virtual threads (Java 21) for I/O-bound sink operations
        // Each sink gets its own thread pool so slow sinks don't block fast sinks
        this.executor = Executors.newThreadPerTaskExecutor(
            Thread.ofVirtual()
                  .name(name + "-vt-", 0)
                  .factory()
        );

        log.info("Sink '{}' initialized — format={}, rateLimit={}/sec",
            name, config.getFormat(), config.getRateLimitPerSecond());
    }

    @Override
    public CompletableFuture<SinkResult> send(DataRecord record) {
        return CompletableFuture.supplyAsync(() -> {
            long startMs = System.currentTimeMillis();

            try {
                // 1. Transform the record
                byte[] payload = transformer.transform(record);

                // 2. Acquire rate limit token (blocks if over limit — backpressure)
                rateLimiter.acquire();

                // 3. Simulate mock I/O
                doSend(record, payload);

                // 4. Simulate occasional transient failures (for retry testing)
                if (random.nextDouble() < SIMULATED_FAILURE_RATE) {
                    throw new RuntimeException("Simulated transient network error");
                }

                long duration = System.currentTimeMillis() - startMs;
                return SinkResult.builder(record.getId(), name)
                    .status(SinkResult.Status.SUCCESS)
                    .duration(duration)
                    .build();

            } catch (TransformationException e) {
                log.warn("Transform failed for record {} in sink {}: {}",
                    record.getId(), name, e.getMessage());
                return SinkResult.builder(record.getId(), name)
                    .status(SinkResult.Status.FAILURE)
                    .error("Transform: " + e.getMessage())
                    .duration(System.currentTimeMillis() - startMs)
                    .build();

            } catch (Exception e) {
                log.debug("Send failed for record {} in sink {}: {}",
                    record.getId(), name, e.getMessage());
                return SinkResult.builder(record.getId(), name)
                    .status(SinkResult.Status.FAILURE)
                    .error(e.getMessage())
                    .duration(System.currentTimeMillis() - startMs)
                    .build();
            }
        }, executor);
    }

    /**
     * Subclasses implement the actual mock I/O here.
     * This method runs inside the virtual thread executor.
     */
    protected abstract void doSend(DataRecord record, byte[] payload) throws Exception;

    @Override
    public String getName() { return name; }

    @Override
    public void shutdown() {
        log.info("Shutting down sink: {}", name);
        executor.shutdown();
        try {
            if (!executor.awaitTermination(10, TimeUnit.SECONDS)) {
                executor.shutdownNow();
            }
        } catch (InterruptedException e) {
            executor.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }
}
