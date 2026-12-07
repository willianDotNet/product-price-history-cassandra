using PriceHistory.Domain.Models;

namespace PriceHistory.Domain.Abstractions;

public interface IIngestionPipeline
{
    ValueTask<bool> EnqueueAsync(PriceEventIngestItem item, CancellationToken cancellationToken = default);

    Task<IngestionBatchResult> EnqueueBatchAsync(
        IReadOnlyList<PriceEventIngestItem> items,
        bool rejectOnFull = false,
        CancellationToken cancellationToken = default);

    Task FlushAsync(CancellationToken cancellationToken = default);

    BackpressureStats GetStats();
}
