# Evolution Plan

## Phase 1 — MVP (Implemented)
- Clear separation between master price (`MasterProduct` in PostgreSQL) and history (`PriceChangeEvent` in Cassandra / InMemory fallback).
- Batch ingestion and query by `sku` + `[from, to]` period in `changed_at DESC` order.
- CQL schema with `(sku, year_month)` partition key and `default_time_to_live`.

## Phase 2 — Observability, Backpressure, and Comparison (Implemented)
- Bounded pipeline with `Channel<PriceEventIngestItem>`, micro-batches, and *backpressure* counters (`BackpressureWaitCount`, `TotalDropped`, `PeakQueueDepth`).
- Concurrent traffic simulator (`POST /api/simulator/traffic`) measuring allocations and GC (Gen0/Gen1/Gen2).
- Comparative benchmark endpoint (`POST /api/benchmarks/compare`) between partitioned and relational storage.
- OpenTelemetry instrumentation (`Meter`, `ActivitySource`, runtime/GC, and ASP.NET Core).

## Phase 3 — Next Steps in Production
- OTLP export to Prometheus + Grafana + Jaeger.
- Dynamic bucket *sharding* (`yyyy-MM-dd` or `bucket_id`) for *hot-key* SKUs exceeding 100k events/month.
- External durable queue (Kafka / RabbitMQ) before the Cassandra consumer to tolerate prolonged unavailability without losing in-memory events.
