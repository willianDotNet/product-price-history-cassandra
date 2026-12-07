using System.Collections.Concurrent;
using PriceHistory.Domain.Abstractions;
using PriceHistory.Domain.Models;
using PriceHistory.Domain.Policies;
using PriceHistory.Domain.ValueObjects;

namespace PriceHistory.Infrastructure.Persistence.InMemory;

/// <summary>
/// Thread-safe in-memory simulation of Cassandra's partitioned storage model:
/// - Composite partition key: (sku, year_month)
/// - Clustering order: changed_at DESC, event_id ASC
/// - Per-row TTL expiration evaluated deterministically via TimeProvider
/// Used for local development without Docker and automated CI tests.
/// </summary>
public sealed class InMemoryPartitionedPriceHistoryStore(
    RetentionPolicy retentionPolicy,
    TimeProvider timeProvider) : IPriceHistoryStore
{
    private readonly record struct StoredEntry(PriceHistoryRecord Record, DateTimeOffset ExpiresAt);

    private sealed class PartitionBucketData
    {
        public readonly object Sync = new();
        public readonly List<StoredEntry> Entries = [];
    }

    private readonly ConcurrentDictionary<PartitionBucket, PartitionBucketData> _partitions = new();

    public string StoreName => "InMemory-Partitioned-Fallback";

    public Task AppendBatchAsync(
        IReadOnlyList<PriceEventIngestItem> items,
        CancellationToken cancellationToken = default)
    {
        if (items.Count == 0)
        {
            return Task.CompletedTask;
        }

        var now = timeProvider.GetUtcNow();

        for (var i = 0; i < items.Count; i++)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var item = items[i];
            var bucket = PartitionBucket.FromTimestamp(item.Sku, item.ChangedAt);
            var ttl = item.TtlSeconds > 0 ? item.TtlSeconds : retentionPolicy.TtlSeconds;
            var expiresAt = now.AddSeconds(ttl);

            var record = new PriceHistoryRecord(
                EventId: item.EventId == Guid.Empty ? Guid.NewGuid() : item.EventId,
                Sku: bucket.Sku,
                YearMonth: bucket.YearMonth,
                ChangedAt: item.ChangedAt,
                OldPrice: item.OldPrice,
                NewPrice: item.NewPrice,
                Currency: string.IsNullOrWhiteSpace(item.Currency) ? "BRL" : item.Currency,
                Reason: item.Reason,
                Source: item.Source,
                TtlSeconds: ttl);

            var partition = _partitions.GetOrAdd(bucket, static _ => new PartitionBucketData());
            lock (partition.Sync)
            {
                partition.Entries.Add(new StoredEntry(record, expiresAt));
            }
        }

        return Task.CompletedTask;
    }

    public Task<IReadOnlyList<PriceHistoryRecord>> QueryBySkuAndPeriodAsync(
        string sku,
        DateTimeOffset from,
        DateTimeOffset to,
        int limit = 200,
        CancellationToken cancellationToken = default)
    {
        var buckets = PartitionBucket.EnumerateBucketsDescending(sku, from, to);
        if (buckets.Count == 0 || limit <= 0)
        {
            return Task.FromResult<IReadOnlyList<PriceHistoryRecord>>([]);
        }

        var now = timeProvider.GetUtcNow();
        var results = new List<PriceHistoryRecord>(Math.Min(limit, 256));

        foreach (var bucket in buckets)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (!_partitions.TryGetValue(bucket, out var partition))
            {
                continue;
            }

            List<PriceHistoryRecord> bucketMatches;
            lock (partition.Sync)
            {
                // Lazy TTL compaction just like Cassandra tombstones/TTL expiration
                partition.Entries.RemoveAll(e => e.ExpiresAt <= now);

                bucketMatches = new List<PriceHistoryRecord>();
                foreach (var entry in partition.Entries)
                {
                    if (entry.Record.ChangedAt >= from && entry.Record.ChangedAt <= to)
                    {
                        bucketMatches.Add(entry.Record);
                    }
                }
            }

            bucketMatches.Sort(static (a, b) =>
            {
                var cmp = b.ChangedAt.CompareTo(a.ChangedAt);
                return cmp != 0 ? cmp : a.EventId.CompareTo(b.EventId);
            });

            foreach (var match in bucketMatches)
            {
                results.Add(match);
                if (results.Count >= limit)
                {
                    return Task.FromResult<IReadOnlyList<PriceHistoryRecord>>(results);
                }
            }
        }

        return Task.FromResult<IReadOnlyList<PriceHistoryRecord>>(results);
    }

    public Task<IReadOnlyList<PartitionStats>> GetPartitionStatsAsync(
        string sku,
        CancellationToken cancellationToken = default)
    {
        var normalizedSku = sku.Trim().ToUpperInvariant();
        var now = timeProvider.GetUtcNow();
        var stats = new List<PartitionStats>();

        foreach (var (bucket, partition) in _partitions)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (!string.Equals(bucket.Sku, normalizedSku, StringComparison.Ordinal))
            {
                continue;
            }

            long count;
            lock (partition.Sync)
            {
                partition.Entries.RemoveAll(e => e.ExpiresAt <= now);
                count = partition.Entries.Count;
            }

            if (count > 0)
            {
                stats.Add(new PartitionStats(
                    bucket.Sku,
                    bucket.YearMonth,
                    count,
                    count > PartitionBucket.RecommendedMaxEventsPerPartition));
            }
        }

        stats.Sort(static (a, b) => string.Compare(b.YearMonth, a.YearMonth, StringComparison.Ordinal));
        return Task.FromResult<IReadOnlyList<PartitionStats>>(stats);
    }
}
