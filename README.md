# High-Throughput Fan-Out Engine

A production-grade Java 21 application that reads records from flat-file sources and
fans them out to multiple specialized sink systems concurrently — with throttling, retries,
backpressure, and zero data loss guarantees.

---

## Table of Contents
1. [Setup Instructions](#setup-instructions)
2. [Architecture Diagram](#architecture-diagram)
3. [Design Decisions](#design-decisions)
4. [Assumptions](#assumptions)
5. [Configuration Reference](#configuration-reference)
6. [Project Structure](#project-structure)
7. [AI Prompts Used](#ai-prompts-used)

---

## Setup Instructions

### Prerequisites
- Java 21+
- Maven 3.9+
- (Optional) Docker & Docker Compose for infrastructure

### Build

```bash
# Clone and build the fat JAR
git clone <repo-url>
cd fanout-engine
mvn package -DskipTests

# Run with constrained heap (demonstrates 100GB file support)
java -Xmx512m --enable-preview -jar target/fanout-engine-1.0.0.jar

# With a custom config file
java -Xmx512m --enable-preview -jar target/fanout-engine-1.0.0.jar /path/to/application.yaml
```

### Run Tests

```bash
mvn test
```

### Run with Docker Compose

```bash
docker compose up --build
```

### Configuration

Edit `src/main/resources/application.yaml`:

```yaml
fanout:
  ingestion:
    file-path: "sample-data/records.csv"  # Path to your source file
    file-format: "CSV"                    # CSV or JSONL
    queue-capacity: 10000                  # Backpressure queue size

  sinks:
    rest-api:
      rate-limit-per-second: 50
    wide-column-db:
      rate-limit-per-second: 1000
```

---

## Architecture Diagram

```
Source File (CSV/JSONL)
        │  streaming (1 record at a time)
        ▼
  [RecordReader] ──────────────────────────────────────────────────┐
        │                                                          │ BACKPRESSURE:
        ▼                                                          │ queue.put() blocks
  [BlockingQueue, bounded]                                         │ when full
        │
        ▼  dispatcher loop
  [FanOutOrchestrator]
     CompletableFuture.allOf(...)
        │
   ┌────┴────────────────────────────────────────────┐
   ▼         ▼               ▼                       ▼
[REST Sink] [gRPC Sink]  [MQ Sink]            [DB Sink]
JSON format  Protobuf     XML format           Avro format
50 rps       200 rps      500 rps              1000 rps
   │              Each sink runs on its own virtual thread pool
   │
   ▼
[ResilientSinkWrapper] — retry up to 3× with exponential backoff
   │
   ▼
[DLQ] — failed records written to output/dlq.jsonl

[MetricsCollector + StatusReporter] — prints status every 5 seconds
```

See [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) for detailed diagrams.

---

## Design Decisions

### 1. Backpressure: `LinkedBlockingQueue` with Bounded Capacity

**Problem:** If the file reader is faster than the sinks, unbounded buffering leads to OOM.

**Solution:** A `LinkedBlockingQueue` with a configurable `queue-capacity` (default 10,000).
The producer thread calls `queue.put(record)` which **blocks automatically** when the queue
is full. This provides natural backpressure with zero additional synchronization code.

> Alternative considered: Java 9 Flow API (Reactive Streams). Rejected because it adds
> complexity for the same semantic result, and `BlockingQueue` integrates more naturally
> with the virtual-thread model.

### 2. Concurrency: Java 21 Virtual Threads

**Problem:** Each sink performs I/O-bound operations (HTTP calls, DB writes) that block
a thread. Platform threads are expensive (1MB stack each). We need thousands of concurrent ops.

**Solution:** Each sink gets a `newThreadPerTaskExecutor` backed by virtual threads
(`Thread.ofVirtual()`). Virtual threads are lightweight (KB-scale stack, JVM-managed),
making it safe to block them during I/O. The JVM parks virtual threads and reuses carrier
threads (platform threads) for CPU work.

**Why per-sink thread pools instead of a shared pool?** A slow sink (REST at 50rps) must
not block fast sinks (DB at 1000rps). Isolation guarantees independent scaling.

**Metrics counters:** `LongAdder` instead of `AtomicLong`. Under high contention from
many virtual threads, `LongAdder` maintains per-thread cells and sums them on read —
significantly lower contention than CAS-looping `AtomicLong`.

### 3. Rate Limiting: Guava `RateLimiter` (Token Bucket)

**Problem:** Each sink has a maximum throughput limit (e.g., REST: 50 req/sec).

**Solution:** Guava's `RateLimiter.create(permitsPerSecond)` implements a **token bucket**
algorithm. Calling `rateLimiter.acquire()` blocks the virtual thread if the rate would be
exceeded. This is:
- **Thread-safe** out of the box.
- **Burst-tolerant** (accumulates tokens during quiet periods, up to 1 second of burst).
- **Precise** (uses `System.nanoTime()` internally).

### 4. Retry Logic: Exponential Backoff via `CompletableFuture` Chaining

Retries are implemented as `CompletableFuture` chains (not blocking retry loops), keeping
the retry coordination non-blocking:

```
send(record)
  .thenCompose(result -> if failed && retries < max: sleep(delay * 2^attempt) → retry)
  .thenCompose(result -> if still failed: route to DLQ)
```

Max 3 retries with base delay of 200ms: delays are 200ms, 400ms, 800ms.

### 5. Transformation: Strategy Pattern

Each sink uses a `Transformer` strategy (JSON, Protobuf, XML, Avro). The `AbstractMockSink`
holds a `Transformer` reference injected by the `TransformerFactory`. Adding a new format
requires: (1) implement `Transformer`, (2) add one `case` to `TransformerFactory`. Zero
orchestrator changes.

### 6. Extensibility: Adding a 5th Sink (e.g., Elasticsearch)

```java
// 1. Create the sink class
public class ElasticsearchSink extends AbstractMockSink {
    public ElasticsearchSink(AppConfig.SinkConfig config) {
        super("ElasticsearchSink", config);
    }
    @Override
    protected void doSend(DataRecord record, byte[] payload) throws Exception {
        // HTTP POST to /_bulk endpoint
    }
}

// 2. Add to SinkFactory.createSinks()
// 3. Add to application.yaml
// FanOutOrchestrator requires ZERO changes
```

### 7. Memory Management

The application is designed to run with `-Xmx512m` on files up to 100GB:

- `BufferedReader` with 64KB I/O buffer — reads one line at a time, never loads full file.
- `BlockingQueue` capacity limits buffered records (10,000 records × ~1KB avg = ~10MB).
- `CompletableFuture` chains don't retain record references after completion.
- `LongAdder` and `AtomicLong` for metrics — no record data stored in metrics layer.
- DLQ uses `BufferedWriter` with `flush()` per record — O(1) memory footprint.

---

## Assumptions

1. **File encoding:** UTF-8 is assumed for all source files.
2. **CSV format:** RFC 4180-compliant (quoted fields, escaped double-quotes). Header row required.
3. **JSONL format:** One valid JSON object per line; blank lines are skipped.
4. **Network conditions:** Mock sinks simulate 0–15ms latency. Failure rate is fixed at 5% to exercise retry logic.
5. **Protobuf schema:** No pre-compiled `.proto` schema exists for arbitrary records. The Protobuf transformer hand-encodes a flexible wire format. In production, you would run `protoc` against a versioned `.proto` schema.
6. **Avro schema:** Dynamic schema using a string map. In production, this would be registered with a Confluent Schema Registry.
7. **gRPC:** Mock implementation simulates unary calls. Real implementation would use the `grpc-java` library with generated stubs.
8. **Rate limits:** Applied per sink instance, not per destination host (relevant if multiple instances run).
9. **DLQ replay:** DLQ records are written but replay is out of scope. The JSONL format makes them trivially reprocessable.
10. **Ordering:** No guaranteed ordering across sinks. Each sink processes records at its own rate.

---

## Configuration Reference

```yaml
fanout:
  ingestion:
    file-path: "sample-data/records.csv"   # Required: source file path
    file-format: "CSV"                      # CSV | JSONL
    batch-size: 500                         # (reserved for future batching)
    queue-capacity: 10000                   # BlockingQueue size (backpressure)

  observability:
    report-interval-seconds: 5              # Status print frequency

  sinks:
    rest-api:
      enabled: true
      endpoint: "http://api.internal/ingest"
      rate-limit-per-second: 50
      timeout-ms: 5000
      max-retries: 3
      retry-delay-ms: 200                   # Base delay; doubles per retry
      thread-pool-size: 10
      format: "JSON"

    grpc:
      enabled: true
      host: "grpc.internal"
      port: 9090
      rate-limit-per-second: 200
      format: "PROTOBUF"

    message-queue:
      enabled: true
      broker: "kafka:9092"
      topic: "fanout-topic"
      rate-limit-per-second: 500
      format: "XML"

    wide-column-db:
      enabled: true
      contact-points: "cassandra:9042"
      keyspace: "fanout_ks"
      table: "records"
      rate-limit-per-second: 1000
      format: "AVRO"

  dlq:
    enabled: true
    output-file: "output/dlq.jsonl"         # Failed records (after max retries)
```

---

## Project Structure

```
fanout-engine/
├── src/
│   ├── main/java/com/fanout/
│   │   ├── FanOutEngine.java              # Main entry point
│   │   ├── config/
│   │   │   ├── AppConfig.java             # Config POJOs
│   │   │   └── ConfigLoader.java          # YAML parser
│   │   ├── ingestion/
│   │   │   ├── RecordReader.java          # Interface (Strategy)
│   │   │   ├── CsvRecordReader.java       # Streaming CSV reader
│   │   │   ├── JsonlRecordReader.java     # Streaming JSONL reader
│   │   │   └── RecordReaderFactory.java   # Factory
│   │   ├── model/
│   │   │   ├── DataRecord.java            # Core record model
│   │   │   └── SinkResult.java            # Result envelope
│   │   ├── transformation/
│   │   │   ├── Transformer.java           # Strategy interface
│   │   │   ├── JsonTransformer.java       # JSON (REST)
│   │   │   ├── XmlTransformer.java        # XML (MQ)
│   │   │   ├── ProtobufTransformer.java   # Protobuf (gRPC)
│   │   │   ├── AvroTransformer.java       # Avro (DB)
│   │   │   └── TransformerFactory.java    # Factory
│   │   ├── sink/
│   │   │   ├── DataSink.java              # Strategy interface
│   │   │   ├── AbstractMockSink.java      # Base: rate limit, vthread pool
│   │   │   ├── RestApiSink.java           # Mock HTTP/2 POST
│   │   │   ├── GrpcSink.java              # Mock gRPC unary
│   │   │   ├── MessageQueueSink.java      # Mock Kafka publish
│   │   │   ├── WideColumnDbSink.java      # Mock Cassandra UPSERT
│   │   │   └── SinkFactory.java           # Factory
│   │   ├── resilience/
│   │   │   ├── ResilientSinkWrapper.java  # Retry + DLQ routing
│   │   │   └── DeadLetterQueue.java       # Thread-safe DLQ writer
│   │   ├── orchestration/
│   │   │   └── FanOutOrchestrator.java    # Core pipeline
│   │   └── observability/
│   │       ├── MetricsCollector.java      # LongAdder counters
│   │       └── StatusReporter.java        # 5-second status printer
│   ├── main/resources/
│   │   ├── application.yaml               # Default configuration
│   │   └── logback.xml                    # Logging config
│   └── test/java/com/fanout/
│       ├── transformation/
│       │   └── TransformerTest.java       # Unit tests (all formats)
│       └── orchestration/
│           └── FanOutOrchestratorTest.java # Integration tests (Mockito)
├── sample-data/
│   ├── records.csv                        # Sample CSV input
│   └── records.jsonl                      # Sample JSONL input
├── docs/
│   └── ARCHITECTURE.md                    # Detailed architecture diagram
├── docker-compose.yml
├── Dockerfile
├── pom.xml
└── README.md
```

---

## AI Prompts Used

The following prompts were used with Claude (claude-sonnet-4-5) during design and implementation:

**Design Prompts:**
- "Design a high-throughput Java fan-out engine. I need to read CSV/JSONL files up to 100GB and dispatch each record to 4 sinks (REST, gRPC, MQ, DB) concurrently. Key constraints: -Xmx512m max heap, configurable rate limits per sink, max 3 retries with exponential backoff, and zero data loss. What's the right architecture? Focus on backpressure and memory management."
- "Should I use Java Flow API or BlockingQueue for backpressure between the file reader and sink dispatcher? What are the tradeoffs for a scenario with 4 slow sinks at different rate limits?"
- "Compare LongAdder vs AtomicLong for metrics counters under high contention from 40+ virtual threads. Which performs better and why?"

**Implementation Prompts:**
- "Implement a streaming CSV parser in Java that reads one line at a time with no external libraries in the hot path. It must handle RFC 4180 quoted fields with embedded commas and escaped double-quotes."
- "Write a Java Strategy pattern for data transformation where each implementation serializes a DataRecord to a different format (JSON, Protobuf wire format, XML, Avro). Include a Factory that maps format strings to implementations."
- "Implement exponential backoff retry logic using CompletableFuture chaining (not a blocking loop). Max 3 retries, doubling delay. After exhaustion, route to a DLQ. The implementation must be non-blocking throughout."
- "Write unit tests for all 4 transformers (JSON, XML, Protobuf, Avro) using JUnit 5. Include edge cases: empty fields, null values, XML special character escaping, and CSV quoted fields with commas."
- "Write integration tests for the FanOutOrchestrator using Mockito. Test: fan-out sends to all sinks, metrics count correctly, empty source produces zero records, concurrency (both sinks start before either completes), and backpressure with 5000 records."
- "Design a Dead Letter Queue class that writes failed records to a JSONL file. Requirements: thread-safe (multiple sink threads write concurrently), every record flushed to disk synchronously before method returns, lock-based (not lock-free since DLQ writes are rare)."

**Architecture Review Prompts:**
- "Review my FanOutOrchestrator design. Is there a risk of CompletableFuture list growing unboundedly for a 100GB file with 100M records? How do I prune completed futures without a memory leak?"
- "What's the right way to implement graceful shutdown for a fan-out pipeline? I need all in-flight CompletableFutures to complete before JVM exit, and all sinks to drain their virtual thread pools."
