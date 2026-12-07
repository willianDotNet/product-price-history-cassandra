# ADR 001 — Time-Based Partitioning in Cassandra and Master Data in PostgreSQL

- **Status:** Accepted
- **Context:** The system must record high-frequency catalog price changes and query history by SKU and time window, while keeping the current selling price consistent for checkout and storefront.

## Decision

1. **PostgreSQL as the master catalog source of truth (`master_products`):**
   - The current price requires ACID transactions, uniqueness by `sku`, and optimistic concurrency control (`version`).
   - History in Cassandra is **not** queried to determine a product's active price.

2. **Apache Cassandra for immutable history (`price_history_by_sku`):**
   - Composite partition key: `((sku, year_month))` with `yyyy-MM` format.
   - *Clustering* key: `(changed_at DESC, event_id ASC)`.
   - Native retention via `default_time_to_live = 7776000` (90 days) and `TimeWindowCompactionStrategy`.

## Consequences

- **Positive:**
  - Time-bounded partitions prevent unbounded *wide row* growth for very active SKUs.
  - Reads by `(sku, period)` perform sequential *range scans* only on the monthly buckets intersecting `[from, to]`.
  - Automatic TTL expiration eliminates bulk cleanup *jobs*.
- **Negative / Caveats:**
  - Queries without `sku` (e.g., *"all products that changed price today"*) are not directly served by this table and would require another projection or *analytics*.
  - Very long intervals (e.g., 24 months) require multiple sequential/parallel accesses per monthly bucket.
