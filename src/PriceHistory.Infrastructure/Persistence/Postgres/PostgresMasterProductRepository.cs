using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Logging;
using PriceHistory.Domain.Abstractions;
using PriceHistory.Domain.Entities;
using PriceHistory.Domain.Models;
using PriceHistory.Domain.Policies;

namespace PriceHistory.Infrastructure.Persistence.Postgres;

public sealed class PostgresMasterProductRepository(
    MasterCatalogDbContext dbContext,
    IIngestionPipeline ingestionPipeline,
    RetentionPolicy retentionPolicy,
    TimeProvider timeProvider,
    ILogger<PostgresMasterProductRepository> logger) : IMasterProductRepository
{
    public async Task<MasterProduct?> GetBySkuAsync(string sku, CancellationToken cancellationToken = default)
    {
        var normalizedSku = sku.Trim().ToUpperInvariant();
        return await dbContext.MasterProducts
            .AsNoTracking()
            .FirstOrDefaultAsync(x => x.Sku == normalizedSku, cancellationToken);
    }

    public async Task<MasterPriceUpdateResult> UpsertPriceAsync(
        string sku,
        MasterPriceUpdateRequest request,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(sku);
        var normalizedSku = sku.Trim().ToUpperInvariant();
        var now = timeProvider.GetUtcNow();

        var existing = await dbContext.MasterProducts
            .FirstOrDefaultAsync(x => x.Sku == normalizedSku, cancellationToken);

        decimal previousPrice;
        long newVersion;

        if (existing is null)
        {
            previousPrice = request.NewPrice;
            newVersion = 1;
            existing = new MasterProduct
            {
                Sku = normalizedSku,
                Name = string.IsNullOrWhiteSpace(request.Name) ? normalizedSku : request.Name.Trim(),
                Currency = string.IsNullOrWhiteSpace(request.Currency) ? "BRL" : request.Currency.Trim().ToUpperInvariant(),
                CurrentPrice = request.NewPrice,
                UpdatedAt = now,
                Version = newVersion
            };
            dbContext.MasterProducts.Add(existing);
        }
        else
        {
            previousPrice = existing.CurrentPrice;
            newVersion = existing.Version + 1;
            if (!string.IsNullOrWhiteSpace(request.Name))
            {
                existing.Name = request.Name.Trim();
            }
            existing.Currency = string.IsNullOrWhiteSpace(request.Currency)
                ? existing.Currency
                : request.Currency.Trim().ToUpperInvariant();
            existing.CurrentPrice = request.NewPrice;
            existing.UpdatedAt = now;
            existing.Version = newVersion;
        }

        await dbContext.SaveChangesAsync(cancellationToken);

        var historyItem = new PriceEventIngestItem(
            EventId: Guid.NewGuid(),
            Sku: normalizedSku,
            ChangedAt: now,
            OldPrice: previousPrice,
            NewPrice: existing.CurrentPrice,
            Currency: existing.Currency,
            Reason: request.Reason,
            Source: request.Source,
            TtlSeconds: retentionPolicy.TtlSeconds);

        var enqueued = false;
        try
        {
            enqueued = await ingestionPipeline.EnqueueAsync(historyItem, cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            // Master price in PostgreSQL is already committed; history is strictly secondary/audit.
            logger.LogWarning(
                ex,
                "Master price updated for SKU {Sku} (v{Version}), but history enqueue failed.",
                normalizedSku,
                newVersion);
        }

        return new MasterPriceUpdateResult(
            Sku: normalizedSku,
            PreviousPrice: previousPrice,
            CurrentPrice: existing.CurrentPrice,
            Version: newVersion,
            UpdatedAt: now,
            HistoryEventEnqueued: enqueued);
    }
}
