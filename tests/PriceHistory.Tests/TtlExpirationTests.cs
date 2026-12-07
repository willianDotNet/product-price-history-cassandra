using PriceHistory.Domain.Models;
using PriceHistory.Domain.Policies;
using PriceHistory.Infrastructure.Persistence.InMemory;

namespace PriceHistory.Tests;

public sealed class TtlExpirationTests
{
    private sealed class AdjustableTimeProvider(DateTimeOffset initialUtc) : TimeProvider
    {
        private DateTimeOffset _utcNow = initialUtc;
        public override DateTimeOffset GetUtcNow() => _utcNow;
        public void Advance(TimeSpan delta) => _utcNow = _utcNow.Add(delta);
    }

    [Fact]
    public async Task ExpiredRecords_AreExcludedAfterTtlElapses()
    {
        var start = new DateTimeOffset(2026, 4, 1, 10, 0, 0, TimeSpan.Zero);
        var clock = new AdjustableTimeProvider(start);
        var store = new InMemoryPartitionedPriceHistoryStore(new RetentionPolicy(60), clock);

        var shortLived = new PriceEventIngestItem(
            Guid.NewGuid(), "SKU-TTL", start, 100m, 95m, "BRL", "flash", "api", TtlSeconds: 60);

        var longLived = new PriceEventIngestItem(
            Guid.NewGuid(), "SKU-TTL", start.AddSeconds(10), 95m, 90m, "BRL", "regular", "api", TtlSeconds: 3600);

        await store.AppendBatchAsync([shortLived, longLived]);

        var beforeExpiry = await store.QueryBySkuAndPeriodAsync("SKU-TTL", start.AddMinutes(-1), start.AddMinutes(5));
        Assert.Equal(2, beforeExpiry.Count);

        clock.Advance(TimeSpan.FromSeconds(61));

        var afterShortExpiry = await store.QueryBySkuAndPeriodAsync("SKU-TTL", start.AddMinutes(-1), start.AddMinutes(5));
        Assert.Single(afterShortExpiry);
        Assert.Equal(90m, afterShortExpiry[0].NewPrice);

        clock.Advance(TimeSpan.FromHours(1));

        var afterAllExpired = await store.QueryBySkuAndPeriodAsync("SKU-TTL", start.AddMinutes(-1), start.AddMinutes(5));
        Assert.Empty(afterAllExpired);
    }
}
