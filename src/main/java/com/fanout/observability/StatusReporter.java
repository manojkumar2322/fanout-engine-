package com.fanout.observability;

import com.fanout.resilience.DeadLetterQueue;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Prints a status update to the console every N seconds (default 5).
 * Runs on a single daemon thread to avoid interfering with sink threads.
 */
public class StatusReporter implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(StatusReporter.class);

    private final MetricsCollector metrics;
    private final DeadLetterQueue dlq;
    private final ScheduledExecutorService scheduler;
    private final int intervalSeconds;

    public StatusReporter(MetricsCollector metrics, DeadLetterQueue dlq, int intervalSeconds) {
        this.metrics = metrics;
        this.dlq = dlq;
        this.intervalSeconds = intervalSeconds;
        this.scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "status-reporter");
            t.setDaemon(true);
            return t;
        });
    }

    public void start() {
        scheduler.scheduleAtFixedRate(this::printStatus, intervalSeconds, intervalSeconds, TimeUnit.SECONDS);
        log.info("Status reporter started — reporting every {}s", intervalSeconds);
    }

    private void printStatus() {
        long total = metrics.getTotalProcessed();
        long success = metrics.getTotalSuccess();
        long failure = metrics.getTotalFailure();
        long dlqCount = metrics.getTotalDlq();
        double overallTps = metrics.getOverallThroughput();
        double intervalTps = metrics.getIntervalThroughput();

        StringBuilder sb = new StringBuilder();
        sb.append("\n╔══════════════════════════════════════════════════════════╗\n");
        sb.append(String.format("║  Fan-Out Engine Status Report (every %ds)%s║\n",
            intervalSeconds, " ".repeat(Math.max(0, 20 - String.valueOf(intervalSeconds).length()))));
        sb.append("╠══════════════════════════════════════════════════════════╣\n");
        sb.append(String.format("║  Records Processed : %-36d║\n", total));
        sb.append(String.format("║  Throughput (now)  : %-33.1f/s║\n", intervalTps));
        sb.append(String.format("║  Throughput (avg)  : %-33.1f/s║\n", overallTps));
        sb.append(String.format("║  Success           : %-36d║\n", success));
        sb.append(String.format("║  Failure           : %-36d║\n", failure));
        sb.append(String.format("║  DLQ               : %-36d║\n", dlqCount));
        sb.append("╠══════════════════════════════════════════════════════════╣\n");
        sb.append("║  Per-Sink Breakdown:                                     ║\n");

        Map<String, MetricsCollector.SinkMetrics> sinkMetricsMap = metrics.getSinkMetrics();
        if (sinkMetricsMap.isEmpty()) {
            sb.append("║    (no sink activity yet)                                ║\n");
        } else {
            for (MetricsCollector.SinkMetrics sm : sinkMetricsMap.values()) {
                long s = sm.success.sum();
                long f = sm.failure.sum();
                long d = sm.dlq.sum();
                sb.append(String.format("║  %-18s  OK=%-8d FAIL=%-6d DLQ=%-5d║\n",
                    truncate(sm.sinkName, 18), s, f, d));
            }
        }
        sb.append("╚══════════════════════════════════════════════════════════╝");

        System.out.println(sb);
    }

    private static String truncate(String s, int maxLen) {
        return s.length() <= maxLen ? s : s.substring(0, maxLen - 1) + "…";
    }

    public void printFinalSummary() {
        System.out.println("\n" + "═".repeat(60));
        System.out.println("  FINAL SUMMARY");
        System.out.println("═".repeat(60));
        System.out.printf("  Total Records   : %,d%n", metrics.getTotalProcessed());
        System.out.printf("  Total Success   : %,d%n", metrics.getTotalSuccess());
        System.out.printf("  Total Failure   : %,d%n", metrics.getTotalFailure());
        System.out.printf("  Total DLQ       : %,d%n", metrics.getTotalDlq());
        System.out.printf("  Avg Throughput  : %.1f records/sec%n", metrics.getOverallThroughput());
        if (dlq != null && metrics.getTotalDlq() > 0) {
            System.out.printf("  DLQ file        : %s%n", dlq.getOutputPath());
        }
        System.out.println("═".repeat(60) + "\n");
    }

    @Override
    public void close() {
        scheduler.shutdown();
        try {
            scheduler.awaitTermination(2, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
