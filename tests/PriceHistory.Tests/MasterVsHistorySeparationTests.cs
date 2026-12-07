using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using PriceHistory.Domain.Models;
using PriceHistory.Domain.Policies;
using PriceHistory.Infrastructure.Persistence.Cassandra;
using PriceHistory.Infrastructure.Persistence.InMemory;
using PriceHistory.Infrastructure.Persistence.Postgres;
using PriceHistory.Infrastructure.Pipeline;
using PriceHistory.Infrastructure.Telemetry;

namespace PriceHistory.Tests;

public sealed class MasterVsHistorySeparationTests
{
    [Fact]
    public async Task MasterCatalogRemainsSourceOfTruth_WhileHistoryIsAppendOnly()
    {
        var dbOptions = new DbContextOptionsBuilder<MasterCatalogDbContext>()
            .UseInMemoryDatabase($"MasterSep_{Guid.NewGuid():N}")
            .Options;

        await using var dbContext = new MasterCatalogDbContext(dbOptions);
        var historyStore = new InMemoryPartitionedPriceHistoryStore(
            new RetentionPolicy(3600),
            TimeProvider.System);
        using var metrics = new PriceHistoryMetrics();

        using var pipeline = new BoundedPriceIngestionPipeline(
            historyStore,
            metrics,
            Options.Create(new IngestionPipelineOptions { ChannelCapacity = 32, BatchSize = 10, FlushIntervalMs = 20 }),
            NullLogger<BoundedPriceIngestionPipeline>.Instance);

        var repo = new PostgresMasterProductRepository(
            dbContext,
            pipeline,
            new RetentionPolicy(3600),
            TimeProvider.System,
            NullLogger<PostgresMasterProductRepository>.Instance);

        var v1 = await repo.UpsertPriceAsync("SKU-MASTER", new MasterPriceUpdateRequest("Mechanical Keyboard", 399.90m));
        var v2 = await repo.UpsertPriceAsync("SKU-MASTER", new MasterPriceUpdateRequest("Mechanical Keyboard", 349.90m, Reason: "black-friday"));

        // Master price is immediately authoritative even before the async history pipeline flushes.
        var masterBeforeFlush = await repo.GetBySkuAsync("SKU-MASTER");
        Assert.NotNull(masterBeforeFlush);
        Assert.Equal(349.90m, masterBeforeFlush.CurrentPrice);
        Assert.Equal(2, masterBeforeFlush.Version);
        Assert.Equal(399.90m, v2.PreviousPrice);
        Assert.True(v1.HistoryEventEnqueued);
        Assert.True(v2.HistoryEventEnqueued);

        // Flush history and verify append-only audit trail preserves both transitions.
        await pipeline.FlushAsync();
        var history = await historyStore.QueryBySkuAndPeriodAsync(
            "SKU-MASTER",
            DateTimeOffset.UtcNow.AddMinutes(-5),
            DateTimeOffset.UtcNow.AddMinutes(5));

        Assert.Equal(2, history.Count);
        Assert.Equal(349.90m, history[0].NewPrice);
        Assert.Equal(399.90m, history[0].OldPrice);
        Assert.Equal(399.90m, history[1].NewPrice);
    }
}
