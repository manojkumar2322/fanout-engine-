package com.fanout;

import com.fanout.config.AppConfig;
import com.fanout.config.ConfigLoader;
import com.fanout.ingestion.RecordReader;
import com.fanout.ingestion.RecordReaderFactory;
import com.fanout.observability.MetricsCollector;
import com.fanout.observability.StatusReporter;
import com.fanout.orchestration.FanOutOrchestrator;
import com.fanout.resilience.DeadLetterQueue;
import com.fanout.sink.DataSink;
import com.fanout.sink.SinkFactory;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;

/**
 * Entry point for the High-Throughput Fan-Out Engine.
 *
 * Startup sequence:
 *  1. Load configuration from application.yaml (or path provided via CLI arg).
 *  2. Initialize sinks, DLQ, metrics, and status reporter.
 *  3. Open the source file reader.
 *  4. Run the orchestrator pipeline.
 *  5. Print final summary and shut down cleanly.
 *
 * Run with:  java -Xmx512m -jar fanout-engine.jar [config-path]
 */
public class FanOutEngine {

    private static final Logger log = LoggerFactory.getLogger(FanOutEngine.class);

    public static void main(String[] args) throws Exception {
        System.out.println("""
            ╔════════════════════════════════════════╗
            ║   High-Throughput Fan-Out Engine v1.0  ║
            ╚════════════════════════════════════════╝
            """);

        // 1. Load configuration
        String configPath = args.length > 0 ? args[0] : "application.yaml";
        AppConfig config = ConfigLoader.load(configPath);
        AppConfig.FanOutConfig fanout = config.getFanout();

        log.info("Configuration loaded. Source file: {}", fanout.getIngestion().getFilePath());

        // 2. Initialize infrastructure
        AppConfig.DlqConfig dlqConfig = fanout.getDlq();
        DeadLetterQueue dlq = new DeadLetterQueue(
            dlqConfig != null ? dlqConfig.getOutputFile() : "output/dlq.jsonl",
            dlqConfig == null || dlqConfig.isEnabled()
        );

        MetricsCollector metrics = new MetricsCollector();

        int reportInterval = fanout.getObservability() != null
            ? fanout.getObservability().getReportIntervalSeconds() : 5;
        StatusReporter reporter = new StatusReporter(metrics, dlq, reportInterval);

        // 3. Create sinks and orchestrator
        List<DataSink> sinks = SinkFactory.createSinks(fanout.getSinks());
        FanOutOrchestrator orchestrator = new FanOutOrchestrator(sinks, metrics, dlq, config);

        // 4. Register shutdown hook for graceful termination (Ctrl+C)
        Runtime.getRuntime().addShutdownHook(Thread.ofVirtual().unstarted(() -> {
            log.info("Shutdown hook triggered");
            orchestrator.shutdown();
            reporter.printFinalSummary();
            try { dlq.close(); } catch (Exception ignored) {}
            reporter.close();
        }));

        // 5. Open reader and run pipeline
        reporter.start();
        long startMs = System.currentTimeMillis();

        try (RecordReader reader = RecordReaderFactory.create(fanout.getIngestion())) {
            orchestrator.run(reader);
        }

        long elapsedMs = System.currentTimeMillis() - startMs;
        log.info("Pipeline completed in {}ms", elapsedMs);

        // 6. Final cleanup
        orchestrator.shutdown();
        reporter.printFinalSummary();
        dlq.close();
        reporter.close();
    }
}
