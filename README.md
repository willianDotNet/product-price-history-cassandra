# Product Price History — Apache Cassandra + PostgreSQL + .NET 10

Service for recording and querying **price change history** for a fictional e-commerce catalog, designed for high-volume pricing events with **time-based partitioning in Apache Cassandra**, **relational source of truth in PostgreSQL**, **asynchronous pipeline with *backpressure* in `System.Threading.Channels`**, and **GC/allocation telemetry via OpenTelemetry**.

> **Core principle:** the history database (Cassandra) is **not** the source of truth for the current selling price. The active price lives in PostgreSQL (`master_products`), while Cassandra stores the immutable, partitioned, and auto-expiring (TTL) log of price transitions.

---

## Why This Project Uses These Technologies

- **Apache Cassandra (`CassandraCSharpDriver` + `schema.cql`):** earns a verifiable purpose as storage queried by predictable **SKU + time window** patterns, rather than being adopted just for being NoSQL. Explicit partition key, cardinality, and retention (TTL) decisions make the model's limits measurable.
- **PostgreSQL (`Npgsql` + EF Core):** maintains master catalog data (`master_products`) with transactional consistency and also serves as a relational baseline (`price_history_relational`) for controlled write and read comparison under the same load.
- **C# / .NET 10 (Minimal APIs, `Channel<T>`, `readonly record struct`):** enables discussing concurrency, *backpressure*, micro-batching (*batching*), managed memory usage, and Garbage Collector behavior (Gen0/Gen1/Gen2 and allocated bytes) under real load, without assuming performance superiority before testing.
- **OpenTelemetry:** instruments queue metrics, *backpressure*, query latency, and `.NET` runtime/GC counters.
- **Docker Compose:** spins up Apache Cassandra, PostgreSQL, and the API together for end-to-end validation, while keeping an in-memory partitioned *fallback* (`InMemoryPartitionedPriceHistoryStore`) for automated tests and lightweight local runs without Docker.

---

## Partition Modeling in Cassandra

The `price_history.price_history_by_sku` table ([infra/cassandra/schema.cql](infra/cassandra/schema.cql)) was modeled around the primary query pattern (*"what were the price changes for SKU X in the [from, to] period, from newest to oldest?"*):

```sql
PRIMARY KEY ((sku, year_month), changed_at, event_id)
WITH CLUSTERING ORDER BY (changed_at DESC, event_id ASC)
  AND default_time_to_live = 7776000 -- 90 days
```

1. **Composite partition key `(sku, year_month)` (`yyyy-MM`):** prevents SKUs with thousands of daily updates from creating unbounded *wide rows*. Each partition is bounded to one month of history per SKU, simplifying cardinality reading and enabling `TimeWindowCompactionStrategy`.
2. **Clustering key `(changed_at DESC, event_id ASC)`:** ensures range queries read sequentially from disk in reverse chronological order, without in-memory sorting on the coordinator.
3. **TTL retention (`default_time_to_live = 7776000`):** old records automatically expire after 90 days (or custom per-event TTL), avoiding heavy bulk `DELETE` jobs on history.
4. **Single-partition batches (*Single-Partition Unlogged Batch*):** in `CassandraPriceHistoryStore`, batch events are grouped by `(sku, year_month)` before dispatch, avoiding the distributed *batch* anti-pattern across multiple coordinators.

---

## Separation Between Source of Truth (PostgreSQL) and History (Cassandra)

- `PUT /api/products/{sku}/price` updates `master_products` in PostgreSQL transactionally (with optimistic concurrency control) and **only then** enqueues the `PriceEventIngestItem` event into the bounded channel (`Channel<PriceEventIngestItem>`).
- If the history queue is saturated or delayed, the current product price in PostgreSQL remains intact and immediately queryable at `GET /api/products/{sku}`.
- History is strictly *append-only* and eventually consistent with respect to catalog updates.

---

## Repository Structure

```text
product-price-history-cassandra/
├── src/
│   ├── PriceHistory.Domain/          # Entities, PartitionBucket (sku, yyyy-MM), RetentionPolicy, struct DTOs
│   ├── PriceHistory.Infrastructure/  # EF Core (PostgreSQL), CassandraCSharpDriver, InMemory fallback, Channel<T>, OTel
│   └── PriceHistory.Api/             # Minimal APIs (.NET 10), traffic simulator, and comparative benchmark
├── tests/
│   └── PriceHistory.Tests/           # xUnit tests (partition, ordering, TTL, backpressure, master/history separation)
├── infra/cassandra/schema.cql        # Keyspace and partitioned table with TWCS and TTL
├── docs/
│   ├── architecture.md               # Mermaid diagrams for ingestion, backpressure, and reads
│   ├── adr/001-cassandra-partitioning-and-pg-master.md
│   ├── trade-offs.md
│   └── evolution.md
├── samples/price-events-sample.json  # Sample payload for batch ingestion
├── docker-compose.yml                # Cassandra + PostgreSQL + PriceHistory.Api
└── .github/workflows/ci.yml          # .NET 10 build and test pipeline
```

---

## How to Run Locally (Step by Step)

### Option 1: Quick run without Docker (In-Memory Fallback mode)

Ideal for validating the API, the *backpressure* *pipeline*, the load simulator, and unit tests without spinning up external databases.

1. **Restore, build, and run tests:**
   ```bash
   dotnet restore
   dotnet build --no-restore
   dotnet test --no-restore
   ```
   *(In restricted macOS/CI environments, set `DOTNET_CLI_HOME=/tmp/dotnet_home` if needed.)*

2. **Start the API locally:**
   ```bash
   dotnet run --project src/PriceHistory.Api
   ```

3. **Test the main endpoints:**
   - Check health and active mode (`InMemory-Partitioned-Fallback`):
     ```bash
     curl http://localhost:5000/health
     ```
   - Update the master price (writes to catalog and enqueues history event):
     ```bash
     curl -X PUT http://localhost:5000/api/products/SKU-0001/price \
       -H "Content-Type: application/json" \
       -d '{"name":"Mechanical Keyboard","newPrice":349.90,"currency":"BRL","reason":"summer-promo"}'
     ```
   - Ingest sample batch:
     ```bash
     curl -X POST http://localhost:5000/api/price-history/batch \
       -H "Content-Type: application/json" \
       -d @samples/price-events-sample.json
     ```
   - Query history by SKU and period:
     ```bash
     curl "http://localhost:5000/api/price-history/SKU-0001?limit=50"
     ```
   - Simulate concurrent traffic and observe *backpressure* and GC counters:
     ```bash
     curl -X POST http://localhost:5000/api/simulator/traffic \
       -H "Content-Type: application/json" \
       -d '{"skuCount":25,"eventsPerSku":100,"concurrentWriters":8}'
     ```
   - Compare writes and queries between the partitioned model and the relational table:
     ```bash
     curl -X POST http://localhost:5000/api/benchmarks/compare \
       -H "Content-Type: application/json" \
       -d '{"skuCount":10,"eventsPerSku":50,"queryIterations":20}'
     ```

### Option 2: Full run with Docker Compose (Apache Cassandra + PostgreSQL)

1. Copy `.env.example` to `.env` (optional, defaults already work):
   ```bash
   cp .env.example .env
   ```
2. Start the infrastructure and API:
   ```bash
   docker compose up --build
   ```
   The `cassandra-init` service waits for Cassandra to become healthy and automatically applies [infra/cassandra/schema.cql](infra/cassandra/schema.cql).
3. Verify at `http://localhost:8080/health` that `historyStore` is using `Apache-Cassandra` and `masterStore` is using `Npgsql.EntityFrameworkCore.PostgreSQL`.

---

## Additional Documentation

- [Architecture and Flows (Mermaid)](docs/architecture.md)
- [ADR 001 — Cassandra Partitioning and PostgreSQL Master](docs/adr/001-cassandra-partitioning-and-pg-master.md)
- [Trade-offs and Measurable Limits](docs/trade-offs.md)
- [Evolution Plan (MVP → Scale)](docs/evolution.md)
