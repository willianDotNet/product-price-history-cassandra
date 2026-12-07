using PriceHistory.Domain.Models;

namespace PriceHistory.Domain.Abstractions;

public interface IPriceHistoryStore
{
    string StoreName { get; }

    Task AppendBatchAsync(IReadOnlyList<PriceEventIngestItem> items, CancellationToken cancellationToken = default);

    Task<IReadOnlyList<PriceHistoryRecord>> QueryBySkuAndPeriodAsync(
        string sku,
        DateTimeOffset from,
        DateTimeOffset to,
        int limit = 200,
        CancellationToken cancellationToken = default);

    Task<IReadOnlyList<PartitionStats>> GetPartitionStatsAsync(
        string sku,
        CancellationToken cancellationToken = default);
}
