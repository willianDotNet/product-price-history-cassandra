using PriceHistory.Domain.Models;
using PriceHistory.Domain.Policies;
using PriceHistory.Infrastructure.Persistence.InMemory;

namespace PriceHistory.Tests;

public sealed class PriceHistoryQueryTests
{
    [Fact]
    public async Task QueryBySkuAndPeriod_ReturnsNewestFirstAcrossPartitionsAndIsolatesSkus()
    {
        var store = new InMemoryPartitionedPriceHistoryStore(
            new RetentionPolicy(RetentionPolicy.DefaultTtlSeconds),
            TimeProvider.System);

        var janEvent = new PriceEventIngestItem(
            Guid.NewGuid(), "SKU-100", new DateTimeOffset(2026, 1, 10, 10, 0, 0, TimeSpan.Zero),
            100m, 110m, "BRL", "promo", "api", 3600);

        var febEvent1 = new PriceEventIngestItem(
            Guid.NewGuid(), "SKU-100", new DateTimeOffset(2026, 2, 5, 10, 0, 0, TimeSpan.Zero),
            110m, 120m, "BRL", "reprice", "api", 3600);

        var febEvent2 = new PriceEventIngestItem(
            Guid.NewGuid(), "SKU-100", new DateTimeOffset(2026, 2, 18, 15, 0, 0, TimeSpan.Zero),
            120m, 115m, "BRL", "flash-sale", "api", 3600);

        var otherSkuEvent = new PriceEventIngestItem(
            Guid.NewGuid(), "SKU-999", new DateTimeOffset(2026, 2, 18, 16, 0, 0, TimeSpan.Zero),
            50m, 55m, "BRL", "reprice", "api", 3600);

        await store.AppendBatchAsync([janEvent, febEvent1, febEvent2, otherSkuEvent]);

        var results = await store.QueryBySkuAndPeriodAsync(
            "sku-100",
            new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero),
            new DateTimeOffset(2026, 2, 28, 23, 59, 59, TimeSpan.Zero),
            limit: 10);

        Assert.Equal(3, results.Count);
        Assert.Equal(115m, results[0].NewPrice);
        Assert.Equal("2026-02", results[0].YearMonth);
        Assert.Equal(120m, results[1].NewPrice);
        Assert.Equal(110m, results[2].NewPrice);
        Assert.Equal("2026-01", results[2].YearMonth);
        Assert.All(results, r => Assert.Equal("SKU-100", r.Sku));
    }

    [Fact]
    public async Task QueryBySkuAndPeriod_RespectsLimitAndDateBoundaries()
    {
        var store = new InMemoryPartitionedPriceHistoryStore(
            new RetentionPolicy(RetentionPolicy.DefaultTtlSeconds),
            TimeProvider.System);

        var baseTs = new DateTimeOffset(2026, 3, 10, 12, 0, 0, TimeSpan.Zero);
        var items = Enumerable.Range(0, 10)
            .Select(i => new PriceEventIngestItem(
                Guid.NewGuid(),
                "SKU-LIMIT",
                baseTs.AddHours(i),
                10m + i,
                11m + i,
                "BRL",
                "tick",
                "sim",
                3600))
            .ToArray();

        await store.AppendBatchAsync(items);

        var limited = await store.QueryBySkuAndPeriodAsync(
            "SKU-LIMIT",
            baseTs,
            baseTs.AddHours(9),
            limit: 3);

        Assert.Equal(3, limited.Count);
        Assert.Equal(20m, limited[0].NewPrice);
        Assert.Equal(19m, limited[1].NewPrice);
        Assert.Equal(18m, limited[2].NewPrice);
    }
}
