using Microsoft.EntityFrameworkCore;
using PriceHistory.Domain.Abstractions;
using PriceHistory.Domain.Models;
using PriceHistory.Domain.ValueObjects;

namespace PriceHistory.Infrastructure.Persistence.Postgres;

public sealed class PostgresRelationalPriceHistoryStore(
    IDbContextFactory<MasterCatalogDbContext> dbContextFactory) : IRelationalPriceHistoryStore
{
    public string StoreName => "PostgreSQL-Relational";

    public async Task AppendBatchAsync(
        IReadOnlyList<PriceEventIngestItem> items,
        CancellationToken cancellationToken = default)
    {
        if (items.Count == 0)
        {
            return;
        }

        await using var dbContext = await dbContextFactory.CreateDbContextAsync(cancellationToken);
        var rows = new List<RelationalPriceHistoryRow>(items.Count);

        for (var i = 0; i < items.Count; i++)
        {
            var item = items[i];
            rows.Add(new RelationalPriceHistoryRow
            {
                EventId = item.EventId == Guid.Empty ? Guid.NewGuid() : item.EventId,
                Sku = item.Sku.Trim().ToUpperInvariant(),
                ChangedAt = item.ChangedAt,
                OldPrice = item.OldPrice,
                NewPrice = item.NewPrice,
                Currency = string.IsNullOrWhiteSpace(item.Currency) ? "BRL" : item.Currency,
                Reason = item.Reason,
                Source = item.Source,
                TtlSeconds = item.TtlSeconds
            });
        }

        dbContext.RelationalPriceHistory.AddRange(rows);
        await dbContext.SaveChangesAsync(cancellationToken);
    }

    public async Task<IReadOnlyList<PriceHistoryRecord>> QueryBySkuAndPeriodAsync(
        string sku,
        DateTimeOffset from,
        DateTimeOffset to,
        int limit = 200,
        CancellationToken cancellationToken = default)
    {
        var normalizedSku = sku.Trim().ToUpperInvariant();
        await using var dbContext = await dbContextFactory.CreateDbContextAsync(cancellationToken);

        var rows = await dbContext.RelationalPriceHistory
            .AsNoTracking()
            .Where(x => x.Sku == normalizedSku && x.ChangedAt >= from && x.ChangedAt <= to)
            .OrderByDescending(x => x.ChangedAt)
            .ThenBy(x => x.EventId)
            .Take(limit)
            .ToListAsync(cancellationToken);

        var result = new List<PriceHistoryRecord>(rows.Count);
        foreach (var row in rows)
        {
            result.Add(new PriceHistoryRecord(
                row.EventId,
                row.Sku,
                PartitionBucket.FormatYearMonth(row.ChangedAt),
                row.ChangedAt,
                row.OldPrice,
                row.NewPrice,
                row.Currency,
                row.Reason,
                row.Source,
                row.TtlSeconds));
        }

        return result;
    }
}
