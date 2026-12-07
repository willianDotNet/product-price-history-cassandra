# Architecture — `product-price-history-cassandra`

## Component Overview

The application explicitly separates the **transactional source of truth** (PostgreSQL) from **high-throughput historical storage** (Apache Cassandra), connecting them through a bounded asynchronous *pipeline* (`BoundedPriceIngestionPipeline`) that controls *backpressure*, micro-batches, and memory allocations in .NET 10.

```mermaid
flowchart LR
    Client["Client / Pricing Job"] -->|PUT /price| API["PriceHistory.Api (.NET 10)"]
    Client -->|POST /batch| API
    Client -->|GET /history| API

    API -->|1. Update Master Price| PG[("PostgreSQL\nmaster_products")]
    API -->|2. Enqueue PriceEventIngestItem| CH["Bounded Channel&lt;T&gt;\n(Backpressure + Micro-batch)"]

    CH -->|Single-Partition Batches| CASS[("Apache Cassandra\nprice_history_by_sku\nPK: ((sku, year_month), changed_at DESC)")]
    CH -.->|Local/CI Fallback| MEM[("InMemoryPartitionedStore")]

    API -->|Range Query by Buckets| CASS
    API -->|Benchmark Compare| PGREL[("PostgreSQL\nprice_history_relational")]
    API -->|Metrics &amp; GC Counters| OTEL["OpenTelemetry\n(Meter + ActivitySource)"]
```

## Ingestion Flow with Backpressure and Micro-Batches

1. Producers call `EnqueueAsync` or `EnqueueBatchAsync` using `PriceEventIngestItem` (`readonly record struct`, avoiding heap allocations per event).
2. If `Channel<PriceEventIngestItem>` reaches `ChannelCapacity`:
   - In `rejectOnFull: true` mode, excess events are rejected (`429 Too Many Requests` in the API) and counted in `TotalDropped`.
   - In default mode (`BoundedChannelFullMode.Wait`), the producer waits for free space and increments `BackpressureWaitCount`.
3. A single reader task (`BackgroundService`) drains up to `BatchSize` items (or up to `FlushIntervalMs`) using a reusable buffer, reducing Gen0/Gen2 collections.
4. In `CassandraPriceHistoryStore`, the batch is grouped by partition key `(sku, year_month)` and written as `BatchType.Unlogged` per partition, respecting `TTL`.

```mermaid
sequenceDiagram
    participant P as Producer (API / Simulator)
    participant C as Bounded Channel<PriceEventIngestItem>
    participant W as Background Batch Reader
    participant DB as Cassandra / InMemory Store

    P->>C: TryWrite(item)
    alt Channel has capacity
        C-->>P: true (accepted)
    else Channel full
        P->>C: WriteAsync(item) [Backpressure Wait]
        C-->>P: resumes when reader drains
    end

    loop Every FlushIntervalMs or BatchSize
        W->>C: TryRead into reusable buffer
        W->>DB: AppendBatchAsync (grouped by sku, year_month + TTL)
    end
```

## Period Query Strategy

Given a query `GET /api/price-history/{sku}?from=...&to=...`:
1. `PartitionBucket.EnumerateBucketsDescending(sku, from, to)` generates only the `[yyyy-MM]` months intersecting the range, in descending order.
2. Each `(sku, year_month)` partition is queried sequentially until `limit` is reached, leveraging the physical `changed_at DESC` *clustering*.
