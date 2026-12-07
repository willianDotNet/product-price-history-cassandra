# Trade-offs and Measurable Limits

## 1. `(sku, year_month)` Partitioning vs. Pure `(sku)`
- **Choice:** `(sku, year_month)`.
- **Why:** A single SKU with dynamic pricing can generate tens of thousands of events per month. Partitioning solely by `sku` would create unbounded partitions over the years, degrading compaction and reads.
- **Measurable limit:** `PartitionBucket.RecommendedMaxEventsPerPartition = 100_000`. The `GET /api/price-history/{sku}/partitions` endpoint exposes per-bucket counts and flags when a bucket exceeds the recommended limit (indicating a need for weekly or daily *bucketing*).

## 2. Cassandra vs. Relational Table (`price_history_relational`)
- We do not assume Cassandra superiority upfront. The `POST /api/benchmarks/compare` endpoint runs the same write and query workload against `IPriceHistoryStore` and `IRelationalPriceHistoryStore`, reporting latency (`WriteTotalMs`, `QueryAvgMs`) and allocated bytes (`GC.GetAllocatedBytesForCurrentThread()`).
- At small/medium volumes, a B-Tree index `(sku, changed_at DESC)` in PostgreSQL is competitive and operationally simpler. Cassandra justifies its operational cost when distributed write throughput, TTL retention with TWCS, and partition isolation exceed a single relational node's capacity.

## 3. Backpressure (`Wait` vs. `Reject`) and GC in .NET 10
- **Bounded channel (`BoundedChannelOptions`):** prevents unbounded memory consumption under traffic spikes.
- **`readonly record struct` (`PriceEventIngestItem`, `PriceHistoryRecord`):** avoids individual heap object allocations during enqueueing and reading, reducing pressure on Gen0/Gen2.
- **Micro-batches (`BatchSize` + `FlushIntervalMs`):** reduces network/session calls while maintaining a reusable buffer on the reader *thread*.
