using Cassandra;
using Microsoft.Extensions.Options;
using PriceHistory.Domain.Abstractions;
using PriceHistory.Domain.Models;
using PriceHistory.Domain.Policies;
using PriceHistory.Domain.ValueObjects;

namespace PriceHistory.Infrastructure.Persistence.Cassandra;

/// <summary>
/// Apache Cassandra store using CassandraCSharpDriver prepared statements.
/// Writes are grouped by (sku, year_month) into single-partition UNLOGGED batches
/// so the coordinator avoids cross-partition distributed batch overhead.
/// </summary>
public sealed class CassandraPriceHistoryStore : IPriceHistoryStore, IDisposable
{
    private readonly ISession _session;
    private readonly RetentionPolicy _retentionPolicy;
    private readonly PreparedStatement _insertStmt;
    private readonly PreparedStatement _selectRangeStmt;
    private readonly PreparedStatement _countPartitionStmt;

    public string StoreName => "Apache-Cassandra";

    public CassandraPriceHistoryStore(
        ISession session,
        RetentionPolicy retentionPolicy,
        IOptions<CassandraOptions> options)
    {
        _session = session;
        _retentionPolicy = retentionPolicy;

        var keyspace = options.Value.Keyspace;
        _insertStmt = _session.Prepare(
            $"INSERT INTO {keyspace}.price_history_by_sku " +
            "(sku, year_month, changed_at, event_id, old_price, new_price, currency, reason, source, ttl_seconds) " +
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?) USING TTL ?");

        _selectRangeStmt = _session.Prepare(
            $"SELECT sku, year_month, changed_at, event_id, old_price, new_price, currency, reason, source, ttl_seconds " +
            $"FROM {keyspace}.price_history_by_sku " +
            "WHERE sku = ? AND year_month = ? AND changed_at >= ? AND changed_at <= ? " +
            "ORDER BY changed_at DESC LIMIT ?");

        _countPartitionStmt = _session.Prepare(
            $"SELECT count(*) FROM {keyspace}.price_history_by_sku WHERE sku = ? AND year_month = ?");
    }

    public async Task AppendBatchAsync(
        IReadOnlyList<PriceEventIngestItem> items,
        CancellationToken cancellationToken = default)
    {
        if (items.Count == 0)
        {
            return;
        }

        // Group by composite partition key (sku, year_month) for single-partition unlogged batches.
        var byPartition = new Dictionary<PartitionBucket, List<PriceEventIngestItem>>();
        for (var i = 0; i < items.Count; i++)
        {
            var item = items[i];
            var bucket = PartitionBucket.FromTimestamp(item.Sku, item.ChangedAt);
            if (!byPartition.TryGetValue(bucket, out var list))
            {
                list = [];
                byPartition[bucket] = list;
            }
            list.Add(item);
        }

        var tasks = new List<Task>(byPartition.Count);
        foreach (var (bucket, partitionItems) in byPartition)
        {
            if (partitionItems.Count == 1)
            {
                var item = partitionItems[0];
                var ttl = item.TtlSeconds > 0 ? item.TtlSeconds : _retentionPolicy.TtlSeconds;
                var bound = _insertStmt.Bind(
                    bucket.Sku,
                    bucket.YearMonth,
                    item.ChangedAt,
                    item.EventId == Guid.Empty ? Guid.NewGuid() : item.EventId,
                    item.OldPrice,
                    item.NewPrice,
                    string.IsNullOrWhiteSpace(item.Currency) ? "BRL" : item.Currency,
                    item.Reason,
                    item.Source,
                    ttl,
                    ttl);
                tasks.Add(_session.ExecuteAsync(bound));
            }
            else
            {
                var batch = new BatchStatement().SetBatchType(BatchType.Unlogged);
                foreach (var item in partitionItems)
                {
                    var ttl = item.TtlSeconds > 0 ? item.TtlSeconds : _retentionPolicy.TtlSeconds;
                    batch.Add(_insertStmt.Bind(
                        bucket.Sku,
                        bucket.YearMonth,
                        item.ChangedAt,
                        item.EventId == Guid.Empty ? Guid.NewGuid() : item.EventId,
                        item.OldPrice,
                        item.NewPrice,
                        string.IsNullOrWhiteSpace(item.Currency) ? "BRL" : item.Currency,
                        item.Reason,
                        item.Source,
                        ttl,
                        ttl));
                }
                tasks.Add(_session.ExecuteAsync(batch));
            }
        }

        await Task.WhenAll(tasks).WaitAsync(cancellationToken);
    }

    public async Task<IReadOnlyList<PriceHistoryRecord>> QueryBySkuAndPeriodAsync(
        string sku,
        DateTimeOffset from,
        DateTimeOffset to,
        int limit = 200,
        CancellationToken cancellationToken = default)
    {
        var buckets = PartitionBucket.EnumerateBucketsDescending(sku, from, to);
        if (buckets.Count == 0 || limit <= 0)
        {
            return [];
        }

        var results = new List<PriceHistoryRecord>(Math.Min(limit, 256));
        foreach (var bucket in buckets)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var remaining = limit - results.Count;
            if (remaining <= 0)
            {
                break;
            }

            var bound = _selectRangeStmt.Bind(bucket.Sku, bucket.YearMonth, from, to, remaining);
            var rowSet = await _session.ExecuteAsync(bound).WaitAsync(cancellationToken);

            foreach (var row in rowSet)
            {
                results.Add(new PriceHistoryRecord(
                    EventId: row.GetValue<Guid>("event_id"),
                    Sku: row.GetValue<string>("sku"),
                    YearMonth: row.GetValue<string>("year_month"),
                    ChangedAt: row.GetValue<DateTimeOffset>("changed_at"),
                    OldPrice: row.GetValue<decimal>("old_price"),
                    NewPrice: row.GetValue<decimal>("new_price"),
                    Currency: row.GetValue<string>("currency"),
                    Reason: row.GetValue<string>("reason"),
                    Source: row.GetValue<string>("source"),
                    TtlSeconds: row.GetValue<int>("ttl_seconds")));
            }
        }

        return results;
    }

    public async Task<IReadOnlyList<PartitionStats>> GetPartitionStatsAsync(
        string sku,
        CancellationToken cancellationToken = default)
    {
        var now = DateTimeOffset.UtcNow;
        var buckets = PartitionBucket.EnumerateBucketsDescending(sku, now.AddMonths(-6), now);
        var stats = new List<PartitionStats>(buckets.Count);

        foreach (var bucket in buckets)
        {
            var bound = _countPartitionStmt.Bind(bucket.Sku, bucket.YearMonth);
            var rowSet = await _session.ExecuteAsync(bound).WaitAsync(cancellationToken);
            var count = rowSet.FirstOrDefault()?.GetValue<long>(0) ?? 0L;
            if (count > 0)
            {
                stats.Add(new PartitionStats(
                    bucket.Sku,
                    bucket.YearMonth,
                    count,
                    count > PartitionBucket.RecommendedMaxEventsPerPartition));
            }
        }

        return stats;
    }

    public void Dispose()
    {
        _session.Dispose();
    }
}
