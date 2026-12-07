namespace PriceHistory.Domain.Entities;

/// <summary>
/// Master product record persisted in PostgreSQL.
/// PostgreSQL is the single source of truth for the current catalog price;
/// Cassandra stores only the immutable, time-bucketed price change history.
/// </summary>
public sealed class MasterProduct
{
    public string Sku { get; set; } = string.Empty;
    public string Name { get; set; } = string.Empty;
    public string Currency { get; set; } = "BRL";
    public decimal CurrentPrice { get; set; }
    public DateTimeOffset UpdatedAt { get; set; }
    public long Version { get; set; }
}
