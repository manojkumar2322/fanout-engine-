package com.fanout.observability;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.LongAdder;
import java.util.Map;
import java.util.stream.Collectors;

/**
 * Lock-free metrics collector using LongAdder for high-throughput concurrent updates.
 *
 * LongAdder outperforms AtomicLong under high contention by maintaining
 * per-thread cell counters that are summed on read — perfect for sink threads
 * incrementing counters from many virtual threads simultaneously.
 */
public class MetricsCollector {

    private final LongAdder totalProcessed = new LongAdder();
    private final LongAdder totalSuccess = new LongAdder();
    private final LongAdder totalFailure = new LongAdder();
    private final LongAdder totalDlq = new LongAdder();

    // Per-sink counters: sinkName -> {success, failure, dlq}
    private final ConcurrentHashMap<String, SinkMetrics> sinkMetrics = new ConcurrentHashMap<>();

    private volatile long startTimeMs = System.currentTimeMillis();
    private volatile long lastSnapshotMs = System.currentTimeMillis();
    private volatile long lastSnapshotProcessed = 0;

    public void recordSuccess(String sinkName) {
        totalProcessed.increment();
        totalSuccess.increment();
        sinkMetrics.computeIfAbsent(sinkName, SinkMetrics::new).success.increment();
    }

    public void recordFailure(String sinkName) {
        totalProcessed.increment();
        totalFailure.increment();
        sinkMetrics.computeIfAbsent(sinkName, SinkMetrics::new).failure.increment();
    }

    public void recordDlq(String sinkName) {
        totalProcessed.increment();
        totalDlq.increment();
        sinkMetrics.computeIfAbsent(sinkName, SinkMetrics::new).dlq.increment();
    }

    public long getTotalProcessed() { return totalProcessed.sum(); }
    public long getTotalSuccess() { return totalSuccess.sum(); }
    public long getTotalFailure() { return totalFailure.sum(); }
    public long getTotalDlq() { return totalDlq.sum(); }

    public double getOverallThroughput() {
        long elapsed = System.currentTimeMillis() - startTimeMs;
        return elapsed > 0 ? (totalProcessed.sum() * 1000.0) / elapsed : 0;
    }

    /**
     * Returns throughput since last call to this method (interval throughput).
     */
    public synchronized double getIntervalThroughput() {
        long nowMs = System.currentTimeMillis();
        long nowProcessed = totalProcessed.sum();
        long intervalMs = nowMs - lastSnapshotMs;
        long intervalProcessed = nowProcessed - lastSnapshotProcessed;

        lastSnapshotMs = nowMs;
        lastSnapshotProcessed = nowProcessed;

        return intervalMs > 0 ? (intervalProcessed * 1000.0) / intervalMs : 0;
    }

    public Map<String, SinkMetrics> getSinkMetrics() {
        return Map.copyOf(sinkMetrics);
    }

    public static class SinkMetrics {
        public final String sinkName;
        public final LongAdder success = new LongAdder();
        public final LongAdder failure = new LongAdder();
        public final LongAdder dlq = new LongAdder();

        SinkMetrics(String sinkName) { this.sinkName = sinkName; }
    }
}
