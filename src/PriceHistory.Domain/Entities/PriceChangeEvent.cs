using PriceHistory.Domain.ValueObjects;

namespace PriceHistory.Domain.Entities;

/// <summary>
/// Immutable price change event stored in Cassandra partitioned by (sku, year_month)
/// and clustered by changed_at DESC.
/// </summary>
public sealed class PriceChangeEvent
{
    public Guid EventId { get; init; } = Guid.NewGuid();
    public required string Sku { get; init; }
    public required string YearMonth { get; init; }
    public DateTimeOffset ChangedAt { get; init; }
    public decimal OldPrice { get; init; }
    public decimal NewPrice { get; init; }
    public string Currency { get; init; } = "BRL";
    public string Reason { get; init; } = "catalog-update";
    public string Source { get; init; } = "pricing-api";
    public int TtlSeconds { get; init; }

    public PartitionBucket GetPartitionBucket() => new(Sku, YearMonth);
}
