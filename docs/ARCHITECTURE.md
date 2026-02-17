# Architecture: High-Throughput Fan-Out Engine

## Data Flow Diagram

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                          FAN-OUT ENGINE PIPELINE                            │
└─────────────────────────────────────────────────────────────────────────────┘

  ┌─────────────────────┐
  │    Source File      │
  │  CSV / JSONL /      │
  │  Fixed-Width        │
  │  (up to 100 GB)     │
  └─────────┬───────────┘
            │ line-by-line streaming
            ▼
  ┌─────────────────────┐       ┌──────────────────────────────────────────┐
  │   RecordReader      │       │  Key: Memory stays O(1) regardless of    │
  │  (BufferedReader    │       │  file size. Only 1 record in memory       │
  │   64KB I/O buffer)  │       │  at any given time during ingestion.     │
  └─────────┬───────────┘       └──────────────────────────────────────────┘
            │ DataRecord objects
            │ one at a time
            ▼
  ┌─────────────────────┐       ┌──────────────────────────────────────────┐
  │  BlockingQueue      │◄──────│  BACKPRESSURE MECHANISM                  │
  │  (bounded capacity) │       │  If sinks are slow, queue fills up,      │
  │  Capacity: 10,000   │       │  producer blocks (put() blocks).         │
  └─────────┬───────────┘       │  Memory stays bounded. No OOM.           │
            │                   └──────────────────────────────────────────┘
            ▼ dispatcher loop (main thread)
  ┌─────────────────────────────────────────────────────────────────┐
  │                    FanOutOrchestrator                           │
  │     CompletableFuture.allOf([sink1.send(r), sink2.send(r), …]) │
  └──────┬───────────────┬───────────────┬───────────────┬─────────┘
         │               │               │               │
         ▼               ▼               ▼               ▼
  ┌────────────┐  ┌────────────┐  ┌────────────┐  ┌────────────┐
  │ RestApi    │  │  gRPC      │  │  Message   │  │ WideColumn │
  │  Sink      │  │  Sink      │  │  Queue     │  │  DB Sink   │
  │            │  │            │  │  Sink      │  │            │
  │ Transform  │  │ Transform  │  │ Transform  │  │ Transform  │
  │  → JSON    │  │ → Protobuf │  │  → XML     │  │  → Avro    │
  │            │  │            │  │            │  │            │
  │ RateLimit  │  │ RateLimit  │  │ RateLimit  │  │ RateLimit  │
  │  50 req/s  │  │ 200 req/s  │  │ 500 req/s  │  │ 1000 req/s │
  │            │  │            │  │            │  │            │
  │ VirtualThr │  │ VirtualThr │  │ VirtualThr │  │ VirtualThr │
  │ ExecutorSvc│  │ ExecutorSvc│  │ ExecutorSvc│  │ ExecutorSvc│
  └─────┬──────┘  └─────┬──────┘  └─────┬──────┘  └─────┬──────┘
        │               │               │               │
        ▼               ▼               ▼               ▼
  ┌──────────────────────────────────────────────────────────────┐
  │                ResilientSinkWrapper (per sink)                │
  │                                                              │
  │   Attempt 1 ──► fail ──► wait 200ms                         │
  │   Attempt 2 ──► fail ──► wait 400ms (exponential backoff)   │
  │   Attempt 3 ──► fail ──► wait 800ms                         │
  │   Max retries ──────────────────────────────► DLQ File      │
  └──────────────────────────────────────────────────────────────┘

  ┌──────────────────────────────────────────────────────────────┐
  │                   MetricsCollector                           │
  │  (LongAdder — lock-free, high-throughput counter)           │
  │   ↕ reads every 5 seconds                                   │
  │  StatusReporter ──► Console (formatted status table)        │
  └──────────────────────────────────────────────────────────────┘
```

## Component Descriptions

| Component | Role |
|-----------|------|
| `RecordReader` | Streams records one-at-a-time from source file. Never loads >1 record into memory at once. |
| `BlockingQueue` | Bounded buffer between producer thread and dispatcher. Implements backpressure. |
| `FanOutOrchestrator` | Main event loop. Dispatches each record to all sinks in parallel using `CompletableFuture.allOf()`. |
| `AbstractMockSink` | Base class providing rate limiting, virtual thread pool, and transformation. |
| `ResilientSinkWrapper` | Wraps each sink with exponential-backoff retry logic (max 3 attempts). |
| `DeadLetterQueue` | Persists exhausted records to `output/dlq.jsonl` for later replay. Thread-safe. |
| `MetricsCollector` | Lock-free counters using `LongAdder`. Updated from hundreds of concurrent virtual threads. |
| `StatusReporter` | Daemon thread printing metrics table every 5 seconds. |

## Thread Model

```
Main Thread (dispatcher):
  Reads from BlockingQueue → dispatches to sinks → collects CompletableFutures

Virtual Thread "file-producer":
  Reads source file → puts records into BlockingQueue (blocks when full)

Virtual Thread Pool per sink (e.g., "RestApiSink-vt-0", "RestApiSink-vt-1", ...):
  Handles transformation, rate limiting, and mock I/O

Virtual Thread Pool (retry):
  Manages exponential backoff sleeps for retried records

Daemon Thread "status-reporter":
  Prints metrics table every 5 seconds
```
