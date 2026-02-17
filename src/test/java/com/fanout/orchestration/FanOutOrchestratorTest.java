package com.fanout.orchestration;

import com.fanout.config.AppConfig;
import com.fanout.ingestion.RecordReader;
import com.fanout.model.DataRecord;
import com.fanout.model.SinkResult;
import com.fanout.observability.MetricsCollector;
import com.fanout.resilience.DeadLetterQueue;
import com.fanout.sink.DataSink;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.io.IOException;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

/**
 * Integration tests for FanOutOrchestrator using Mockito mocks.
 * Tests concurrency, fan-out behavior, and zero-data-loss guarantees.
 */
@ExtendWith(MockitoExtension.class)
class FanOutOrchestratorTest {

    @Mock
    private DataSink sinkA;

    @Mock
    private DataSink sinkB;

    @Mock
    private DeadLetterQueue dlq;

    private MetricsCollector metrics;
    private AppConfig config;
    private FanOutOrchestrator orchestrator;

    @BeforeEach
    void setUp() throws IOException {
        metrics = new MetricsCollector();
        config = buildTestConfig();

        when(sinkA.getName()).thenReturn("MockSinkA");
        when(sinkB.getName()).thenReturn("MockSinkB");

        // Default: sinks always succeed
        when(sinkA.send(any())).thenAnswer(inv -> {
            DataRecord r = inv.getArgument(0);
            return CompletableFuture.completedFuture(
                SinkResult.builder(r.getId(), "MockSinkA")
                    .status(SinkResult.Status.SUCCESS).build());
        });
        when(sinkB.send(any())).thenAnswer(inv -> {
            DataRecord r = inv.getArgument(0);
            return CompletableFuture.completedFuture(
                SinkResult.builder(r.getId(), "MockSinkB")
                    .status(SinkResult.Status.SUCCESS).build());
        });
    }

    @Test
    @DisplayName("All records should be sent to all sinks (fan-out)")
    void fanOut_allRecordsSentToAllSinks() throws InterruptedException {
        orchestrator = new FanOutOrchestrator(List.of(sinkA, sinkB), metrics, dlq, config);

        int recordCount = 10;
        orchestrator.run(createReader(recordCount));

        verify(sinkA, times(recordCount)).send(any(DataRecord.class));
        verify(sinkB, times(recordCount)).send(any(DataRecord.class));
    }

    @Test
    @DisplayName("Metrics should correctly count successes")
    void metrics_countsSuccessesCorrectly() throws InterruptedException {
        orchestrator = new FanOutOrchestrator(List.of(sinkA, sinkB), metrics, dlq, config);
        orchestrator.run(createReader(5));

        // 5 records × 2 sinks = 10 success events
        assertEquals(10, metrics.getTotalSuccess());
        assertEquals(0, metrics.getTotalFailure());
        assertEquals(0, metrics.getTotalDlq());
    }

    @Test
    @DisplayName("Failed sends should be counted as failures, not lost")
    void resilience_failuresAreCountedNotLost() throws InterruptedException {
        // SinkB always fails
        when(sinkB.send(any())).thenAnswer(inv -> {
            DataRecord r = inv.getArgument(0);
            return CompletableFuture.completedFuture(
                SinkResult.builder(r.getId(), "MockSinkB")
                    .status(SinkResult.Status.FAILURE)
                    .error("Connection refused").build());
        });

        orchestrator = new FanOutOrchestrator(List.of(sinkA, sinkB), metrics, dlq, config);
        orchestrator.run(createReader(3));

        // SinkA: 3 success. SinkB: 3 failures (after retries by ResilientSinkWrapper).
        assertEquals(3, metrics.getTotalSuccess());
        // Failures or DLQ (after max retries)
        long failedOrDlq = metrics.getTotalFailure() + metrics.getTotalDlq();
        assertTrue(failedOrDlq >= 3, "Every failed record must be accounted for");
    }

    @Test
    @DisplayName("Empty source file should produce zero records processed")
    void emptySource_zeroRecordsProcessed() throws InterruptedException {
        orchestrator = new FanOutOrchestrator(List.of(sinkA), metrics, dlq, config);
        orchestrator.run(createReader(0));

        assertEquals(0, metrics.getTotalProcessed());
        verify(sinkA, never()).send(any());
    }

    @Test
    @DisplayName("Sinks should operate concurrently (both invoked before either completes)")
    void concurrency_sinksOperateInParallel() throws InterruptedException {
        CountDownLatch sinkAStarted = new CountDownLatch(1);
        CountDownLatch sinkBStarted = new CountDownLatch(1);
        CountDownLatch bothStarted = new CountDownLatch(2);

        when(sinkA.send(any())).thenAnswer(inv -> CompletableFuture.supplyAsync(() -> {
            sinkAStarted.countDown();
            bothStarted.countDown();
            try { bothStarted.await(2, TimeUnit.SECONDS); } catch (InterruptedException e) {}
            DataRecord r = inv.getArgument(0);
            return SinkResult.builder(r.getId(), "MockSinkA").status(SinkResult.Status.SUCCESS).build();
        }));

        when(sinkB.send(any())).thenAnswer(inv -> CompletableFuture.supplyAsync(() -> {
            sinkBStarted.countDown();
            bothStarted.countDown();
            try { bothStarted.await(2, TimeUnit.SECONDS); } catch (InterruptedException e) {}
            DataRecord r = inv.getArgument(0);
            return SinkResult.builder(r.getId(), "MockSinkB").status(SinkResult.Status.SUCCESS).build();
        }));

        orchestrator = new FanOutOrchestrator(List.of(sinkA, sinkB), metrics, dlq, config);
        Thread orchThread = new Thread(() -> {
            try { orchestrator.run(createReader(1)); } catch (InterruptedException e) {}
        });
        orchThread.start();

        // Both sinks should start within 2 seconds (concurrent dispatch)
        assertTrue(bothStarted.await(2, TimeUnit.SECONDS),
            "Both sinks should start concurrently, not sequentially");

        orchThread.join(5000);
    }

    @Test
    @DisplayName("Large batch should complete without OOM (backpressure test)")
    @Timeout(30)
    void backpressure_largeBatchCompletesWithoutOOM() throws InterruptedException {
        orchestrator = new FanOutOrchestrator(List.of(sinkA), metrics, dlq, config);
        // 5000 records with tiny queue capacity configured (10)
        orchestrator.run(createReader(5000));

        assertEquals(5000, metrics.getTotalSuccess());
    }

    @Test
    @DisplayName("Orchestrator should gracefully handle concurrent sink shutdown")
    void shutdown_gracefulWithNoActiveFutures() {
        orchestrator = new FanOutOrchestrator(List.of(sinkA, sinkB), metrics, dlq, config);
        assertDoesNotThrow(() -> orchestrator.shutdown());
        verify(sinkA).shutdown();
        verify(sinkB).shutdown();
    }

    // ─── Helpers ──────────────────────────────────────────────────────────────

    private RecordReader createReader(int count) {
        return new RecordReader() {
            @Override
            public Iterator<DataRecord> iterator() {
                return new Iterator<>() {
                    int remaining = count;

                    @Override
                    public boolean hasNext() { return remaining > 0; }

                    @Override
                    public DataRecord next() {
                        if (remaining-- <= 0) throw new NoSuchElementException();
                        DataRecord r = new DataRecord(Map.of(
                            "id", String.valueOf(count - remaining),
                            "value", "test"
                        ));
                        r.setSourceFile("test");
                        return r;
                    }
                };
            }

            @Override
            public String getSourcePath() { return "test://in-memory"; }

            @Override
            public void close() throws IOException {}
        };
    }

    private AppConfig buildTestConfig() {
        AppConfig config = new AppConfig();
        AppConfig.FanOutConfig fanout = new AppConfig.FanOutConfig();

        AppConfig.IngestionConfig ingestion = new AppConfig.IngestionConfig();
        ingestion.setFilePath("test");
        ingestion.setFileFormat("CSV");
        ingestion.setBatchSize(100);
        ingestion.setQueueCapacity(10); // Small capacity to test backpressure
        fanout.setIngestion(ingestion);

        AppConfig.SinksConfig sinksConfig = new AppConfig.SinksConfig();
        sinksConfig.setRestApi(buildSinkConfig("JSON", 1000));
        sinksConfig.setGrpc(buildSinkConfig("PROTOBUF", 1000));
        sinksConfig.setMessageQueue(buildSinkConfig("XML", 1000));
        sinksConfig.setWideColumnDb(buildSinkConfig("AVRO", 1000));
        fanout.setSinks(sinksConfig);

        AppConfig.DlqConfig dlqConfig = new AppConfig.DlqConfig();
        dlqConfig.setEnabled(false);
        fanout.setDlq(dlqConfig);

        config.setFanout(fanout);
        return config;
    }

    private AppConfig.SinkConfig buildSinkConfig(String format, int rateLimit) {
        AppConfig.SinkConfig c = new AppConfig.SinkConfig();
        c.setFormat(format);
        c.setRateLimitPerSecond(rateLimit);
        c.setMaxRetries(1);
        c.setRetryDelayMs(10);
        c.setThreadPoolSize(4);
        return c;
    }
}
