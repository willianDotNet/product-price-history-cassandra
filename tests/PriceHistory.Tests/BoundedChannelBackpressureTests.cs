using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using PriceHistory.Domain.Models;
using PriceHistory.Domain.Policies;
using PriceHistory.Infrastructure.Persistence.Cassandra;
using PriceHistory.Infrastructure.Persistence.InMemory;
using PriceHistory.Infrastructure.Pipeline;
using PriceHistory.Infrastructure.Telemetry;

namespace PriceHistory.Tests;

public sealed class BoundedChannelBackpressureTests
{
    [Fact]
    public async Task EnqueueBatch_RejectsExcessWhenRejectOnFullIsTrue()
    {
        var store = new InMemoryPartitionedPriceHistoryStore(
            new RetentionPolicy(3600),
            TimeProvider.System);
        using var metrics = new PriceHistoryMetrics();
        var options = Options.Create(new IngestionPipelineOptions
        {
            ChannelCapacity = 3,
            BatchSize = 2,
            FlushIntervalMs = 50
        });

        using var pipeline = new BoundedPriceIngestionPipeline(
            store,
            metrics,
            options,
            NullLogger<BoundedPriceIngestionPipeline>.Instance);

        var now = DateTimeOffset.UtcNow;
        var burst = Enumerable.Range(0, 10)
            .Select(i => new PriceEventIngestItem(
                Guid.NewGuid(), "SKU-BP", now.AddSeconds(i), 10m, 11m + i, "BRL", "burst", "test", 3600))
            .ToArray();

        // Pipeline background consumer is not started yet, so channel capacity=3 fills immediately.
        var result = await pipeline.EnqueueBatchAsync(burst, rejectOnFull: true);

        Assert.Equal(3, result.AcceptedCount);
        Assert.Equal(7, result.RejectedCount);
        Assert.Equal(7, pipeline.GetStats().TotalDropped);
    }

    [Fact]
    public async Task EnqueueBatch_AppliesBackpressureWaitAndPersistsAllWhenConsumerRuns()
    {
        var store = new InMemoryPartitionedPriceHistoryStore(
            new RetentionPolicy(3600),
            TimeProvider.System);
        using var metrics = new PriceHistoryMetrics();
        var options = Options.Create(new IngestionPipelineOptions
        {
            ChannelCapacity = 4,
            BatchSize = 4,
            FlushIntervalMs = 20
        });

        using var pipeline = new BoundedPriceIngestionPipeline(
            store,
            metrics,
            options,
            NullLogger<BoundedPriceIngestionPipeline>.Instance);

        await pipeline.StartAsync(CancellationToken.None);

        try
        {
            var now = DateTimeOffset.UtcNow;
            var burst = Enumerable.Range(0, 24)
                .Select(i => new PriceEventIngestItem(
                    Guid.NewGuid(), "SKU-WAIT", now.AddSeconds(i), 50m, 51m + i, "BRL", "burst", "test", 3600))
                .ToArray();

            var result = await pipeline.EnqueueBatchAsync(burst, rejectOnFull: false);
            await pipeline.FlushAsync();

            var stats = pipeline.GetStats();
            var persisted = await store.QueryBySkuAndPeriodAsync(
                "SKU-WAIT",
                now.AddMinutes(-1),
                now.AddMinutes(5),
                limit: 100);

            Assert.Equal(24, result.AcceptedCount);
            Assert.Equal(0, result.RejectedCount);
            Assert.True(stats.BackpressureWaitCount > 0, "Expected bounded channel backpressure waits under burst load.");
            Assert.Equal(24, stats.TotalPersisted);
            Assert.Equal(24, persisted.Count);
        }
        finally
        {
            await pipeline.StopAsync(CancellationToken.None);
        }
    }
}
