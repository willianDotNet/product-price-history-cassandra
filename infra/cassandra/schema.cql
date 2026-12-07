CREATE KEYSPACE IF NOT EXISTS price_history
WITH replication = {
    'class': 'SimpleStrategy',
    'replication_factor': 1
};

USE price_history;

-- Composite partition key (sku, year_month) bounds partition size by month
-- and prevents unbounded wide rows for frequently repriced SKUs.
-- Clustering key (changed_at DESC, event_id ASC) serves newest-first range scans sequentially.
CREATE TABLE IF NOT EXISTS price_history_by_sku (
    sku text,
    year_month text,
    changed_at timestamp,
    event_id uuid,
    old_price decimal,
    new_price decimal,
    currency text,
    reason text,
    source text,
    ttl_seconds int,
    PRIMARY KEY ((sku, year_month), changed_at, event_id)
) WITH CLUSTERING ORDER BY (changed_at DESC, event_id ASC)
  AND default_time_to_live = 7776000
  AND compaction = {
      'class': 'TimeWindowCompactionStrategy',
      'compaction_window_unit': 'DAYS',
      'compaction_window_size': 7
  }
  AND gc_grace_seconds = 86400;
