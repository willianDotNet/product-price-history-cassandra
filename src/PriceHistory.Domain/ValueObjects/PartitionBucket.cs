using System.Globalization;

namespace PriceHistory.Domain.ValueObjects;

/// <summary>
/// Allocation-free value object representing the Cassandra composite partition key (sku, year_month).
/// Bucketing by month prevents unbounded partition growth for high-frequency SKUs.
/// </summary>
public readonly record struct PartitionBucket(string Sku, string YearMonth)
{
    public const string BucketFormat = "yyyy-MM";
    public const int RecommendedMaxEventsPerPartition = 100_000;

    public static PartitionBucket FromTimestamp(string sku, DateTimeOffset timestamp)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(sku);
        var utc = timestamp.UtcDateTime;
        return new PartitionBucket(sku.Trim().ToUpperInvariant(), utc.ToString(BucketFormat, CultureInfo.InvariantCulture));
    }

    public static string FormatYearMonth(DateTimeOffset timestamp) =>
        timestamp.UtcDateTime.ToString(BucketFormat, CultureInfo.InvariantCulture);

    /// <summary>
    /// Enumerates all monthly partition buckets overlapping [from, to] in descending order
    /// so queries read the most recent partitions first.
    /// </summary>
    public static IReadOnlyList<PartitionBucket> EnumerateBucketsDescending(
        string sku,
        DateTimeOffset from,
        DateTimeOffset to)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(sku);
        if (to < from)
        {
            return [];
        }

        var normalizedSku = sku.Trim().ToUpperInvariant();
        var startMonth = new DateTime(from.UtcDateTime.Year, from.UtcDateTime.Month, 1, 0, 0, 0, DateTimeKind.Utc);
        var current = new DateTime(to.UtcDateTime.Year, to.UtcDateTime.Month, 1, 0, 0, 0, DateTimeKind.Utc);

        var buckets = new List<PartitionBucket>();
        while (current >= startMonth)
        {
            buckets.Add(new PartitionBucket(normalizedSku, current.ToString(BucketFormat, CultureInfo.InvariantCulture)));
            current = current.AddMonths(-1);
        }

        return buckets;
    }

    public override string ToString() => $"{Sku}:{YearMonth}";
}
