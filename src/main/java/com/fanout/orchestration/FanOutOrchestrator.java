package com.fanout.orchestration;

import com.fanout.config.AppConfig;
import com.fanout.ingestion.RecordReader;
import com.fanout.model.DataRecord;
import com.fanout.model.SinkResult;
import com.fanout.observability.MetricsCollector;
import com.fanout.resilience.DeadLetterQueue;
import com.fanout.resilience.ResilientSinkWrapper;
import com.fanout.sink.DataSink;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.*;
import java.util.concurrent.*;

/**
 * Core orchestrator that wires together ingestion, fan-out, and observability.
 *
 * Architecture:
 *  - A single producer thread reads records from the source file and places them
 *    into a bounded BlockingQueue (backpressure: producer blocks when queue is full).
 *  - A dispatcher loop drains the queue and fans each record out to ALL sinks
 *    concurrently using CompletableFuture. This is the "fan-out" pattern.
 *  - Each sink runs on its own virtual-thread ExecutorService, ensuring that a
 *    slow sink (e.g., REST with 50rps limit) never blocks a fast sink (DB at 1000rps).
 *  - Results are collected asynchronously and metrics are updated lock-free.
 *
 * Backpressure:
 *  - The BlockingQueue with bounded capacity implements backpressure between the
 *    producer (file reader) and the consumer (dispatcher).
 *  - If all sinks are busy, the dispatcher will slow down, which causes the
 *    BlockingQueue to fill, which blocks the producer — preventing OOM.
 *
 * Zero Data Loss:
 *  - Every record is tracked via CompletableFuture. Failures are retried up to
 *    maxRetries times. After exhaustion, records go to the DLQ file.
 *  - The orchestrator waits for ALL in-flight futures to complete before shutdown.
 */
public class FanOutOrchestrator {

    private static final Logger log = LoggerFactory.getLogger(FanOutOrchestrator.class);
    private static final DataRecord POISON_PILL = new DataRecord(); // sentinel for queue termination

    private final List<DataSink> sinks;
    private final MetricsCollector metrics;
    private final DeadLetterQueue dlq;
    private final AppConfig config;

    public FanOutOrchestrator(
            List<DataSink> rawSinks,
            MetricsCollector metrics,
            DeadLetterQueue dlq,
            AppConfig config) {

        this.metrics = metrics;
        this.dlq = dlq;
        this.config = config;

        // Wrap each sink with retry + DLQ logic
        this.sinks = new ArrayList<>();
        AppConfig.SinksConfig sinksConfig = config.getFanout().getSinks();
        for (DataSink sink : rawSinks) {
            AppConfig.SinkConfig sinkConfig = getSinkConfig(sinksConfig, sink.getName());
            int maxRetries = sinkConfig != null ? sinkConfig.getMaxRetries() : 3;
            int retryDelay = sinkConfig != null ? sinkConfig.getRetryDelayMs() : 200;
            this.sinks.add(new ResilientSinkWrapper(sink, maxRetries, retryDelay, dlq));
        }

        log.info("Orchestrator initialized with {} sinks", this.sinks.size());
    }

    /**
     * Runs the full pipeline:
     *  1. Starts a producer thread to read records into the queue.
     *  2. Dispatches each record to all sinks concurrently.
     *  3. Waits for all in-flight work to complete.
     */
    public void run(RecordReader reader) throws InterruptedException {
        AppConfig.IngestionConfig ingestCfg = config.getFanout().getIngestion();
        int queueCapacity = ingestCfg.getQueueCapacity();

        // Bounded queue for backpressure between reader and dispatcher
        BlockingQueue<DataRecord> queue = new LinkedBlockingQueue<>(queueCapacity);

        // Track all in-flight futures for graceful shutdown
        List<CompletableFuture<Void>> inFlightFutures = new ArrayList<>();
        Object futuresLock = new Object();

        // Producer: reads file on a dedicated virtual thread
        Thread producer = Thread.ofVirtual().name("file-producer").start(() -> {
            try {
                log.info("Producer started: reading from {}", reader.getSourcePath());
                long count = 0;
                for (Iterator<DataRecord> it = reader.iterator(); it.hasNext(); ) {
                    DataRecord record = it.next();
                    queue.put(record); // Blocks if queue is full (backpressure)
                    count++;
                }
                log.info("Producer finished: {} records enqueued", count);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                log.warn("Producer interrupted");
            } catch (Exception e) {
                log.error("Producer error: {}", e.getMessage(), e);
            } finally {
                try {
                    queue.put(POISON_PILL); // Signal end of stream
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
        });

        // Dispatcher loop (main thread): fan out records to all sinks
        long dispatchCount = 0;
        while (true) {
            DataRecord record = queue.take(); // Blocks until record available
            if (record == POISON_PILL) {
                log.info("Dispatcher received end-of-stream signal");
                break;
            }

            dispatchCount++;
            final DataRecord r = record;

            // Fan out to ALL sinks in parallel
            List<CompletableFuture<SinkResult>> futures = new ArrayList<>(sinks.size());
            for (DataSink sink : sinks) {
                futures.add(sink.send(r));
            }

            // Combine all sink futures into one "all done" future, then record metrics
            CompletableFuture<Void> allSinksFuture = CompletableFuture.allOf(
                futures.toArray(new CompletableFuture[0])
            ).thenRun(() -> {
                for (int i = 0; i < futures.size(); i++) {
                    try {
                        SinkResult result = futures.get(i).join();
                        recordMetric(result);
                    } catch (Exception e) {
                        log.error("Unexpected error collecting result: {}", e.getMessage());
                    }
                }
            });

            synchronized (futuresLock) {
                inFlightFutures.add(allSinksFuture);
            }

            // Periodically prune completed futures to avoid unbounded list growth
            if (dispatchCount % 1000 == 0) {
                synchronized (futuresLock) {
                    inFlightFutures.removeIf(CompletableFuture::isDone);
                    log.debug("Dispatched {} records, {} futures in-flight",
                        dispatchCount, inFlightFutures.size());
                }
            }
        }

        // Wait for all remaining in-flight futures to complete (zero data loss guarantee)
        log.info("Waiting for {} in-flight futures to complete...", inFlightFutures.size());
        CompletableFuture<Void> allDone;
        synchronized (futuresLock) {
            allDone = CompletableFuture.allOf(inFlightFutures.toArray(new CompletableFuture[0]));
        }
        allDone.join();

        producer.join();
        log.info("Orchestrator completed — {} records dispatched", dispatchCount);
    }

    private void recordMetric(SinkResult result) {
        switch (result.getStatus()) {
            case SUCCESS -> metrics.recordSuccess(result.getSinkName());
            case FAILURE -> metrics.recordFailure(result.getSinkName());
            case DLQ    -> metrics.recordDlq(result.getSinkName());
        }
    }

    private AppConfig.SinkConfig getSinkConfig(AppConfig.SinksConfig cfg, String sinkName) {
        return switch (sinkName) {
            case "RestApiSink"     -> cfg.getRestApi();
            case "GrpcSink"        -> cfg.getGrpc();
            case "MessageQueueSink"-> cfg.getMessageQueue();
            case "WideColumnDbSink"-> cfg.getWideColumnDb();
            default -> null;
        };
    }

    public void shutdown() {
        log.info("Shutting down {} sinks...", sinks.size());
        sinks.forEach(DataSink::shutdown);
    }
}
