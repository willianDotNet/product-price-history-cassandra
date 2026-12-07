using PriceHistory.Domain.Entities;
using PriceHistory.Domain.Models;

namespace PriceHistory.Domain.Abstractions;

public interface IMasterProductRepository
{
    Task<MasterProduct?> GetBySkuAsync(string sku, CancellationToken cancellationToken = default);

    Task<MasterPriceUpdateResult> UpsertPriceAsync(
        string sku,
        MasterPriceUpdateRequest request,
        CancellationToken cancellationToken = default);
}
