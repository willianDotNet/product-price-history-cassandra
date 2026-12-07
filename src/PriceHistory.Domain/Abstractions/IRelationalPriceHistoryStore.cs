using PriceHistory.Domain.Models;

namespace PriceHistory.Domain.Abstractions;

/// <summary>
/// Relational (PostgreSQL) price history store used exclusively for side-by-side
/// benchmarking and trade-off comparison against the Cassandra partitioned model.
/// </summary>
public interface IRelationalPriceHistoryStore
{
    string StoreName { get; }

    Task AppendBatchAsync(IReadOnlyList<PriceEventIngestItem> items, CancellationToken cancellationToken = default);

    Task<IReadOnlyList<PriceHistoryRecord>> QueryBySkuAndPeriodAsync(
        string sku,
        DateTimeOffset from,
        DateTimeOffset to,
        int limit = 200,
        CancellationToken cancellationToken = default);
}
