using PriceHistory.Domain.ValueObjects;

namespace PriceHistory.Tests;

public sealed class PartitionBucketTests
{
    [Fact]
    public void FromTimestamp_NormalizesSkuAndFormatsYearMonth()
    {
        var ts = new DateTimeOffset(2026, 3, 15, 14, 30, 0, TimeSpan.Zero);

        var bucket = PartitionBucket.FromTimestamp("  sku-abc-123 ", ts);

        Assert.Equal("SKU-ABC-123", bucket.Sku);
        Assert.Equal("2026-03", bucket.YearMonth);
        Assert.Equal("SKU-ABC-123:2026-03", bucket.ToString());
    }

    [Fact]
    public void EnumerateBucketsDescending_CrossesYearBoundaryNewestFirst()
    {
        var from = new DateTimeOffset(2025, 11, 20, 0, 0, 0, TimeSpan.Zero);
        var to = new DateTimeOffset(2026, 2, 5, 23, 59, 59, TimeSpan.Zero);

        var buckets = PartitionBucket.EnumerateBucketsDescending("sku-1", from, to);

        Assert.Equal(4, buckets.Count);
        Assert.Equal("2026-02", buckets[0].YearMonth);
        Assert.Equal("2026-01", buckets[1].YearMonth);
        Assert.Equal("2025-12", buckets[2].YearMonth);
        Assert.Equal("2025-11", buckets[3].YearMonth);
    }

    [Fact]
    public void EnumerateBucketsDescending_ReturnsEmptyWhenRangeIsInverted()
    {
        var from = new DateTimeOffset(2026, 5, 10, 0, 0, 0, TimeSpan.Zero);
        var to = new DateTimeOffset(2026, 5, 1, 0, 0, 0, TimeSpan.Zero);

        var buckets = PartitionBucket.EnumerateBucketsDescending("sku-1", from, to);

        Assert.Empty(buckets);
    }
}
