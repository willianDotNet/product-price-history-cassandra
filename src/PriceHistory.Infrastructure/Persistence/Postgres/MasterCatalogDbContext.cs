using Microsoft.EntityFrameworkCore;
using PriceHistory.Domain.Entities;

namespace PriceHistory.Infrastructure.Persistence.Postgres;

public sealed class RelationalPriceHistoryRow
{
    public Guid EventId { get; set; }
    public string Sku { get; set; } = string.Empty;
    public DateTimeOffset ChangedAt { get; set; }
    public decimal OldPrice { get; set; }
    public decimal NewPrice { get; set; }
    public string Currency { get; set; } = "BRL";
    public string Reason { get; set; } = string.Empty;
    public string Source { get; set; } = string.Empty;
    public int TtlSeconds { get; set; }
}

public sealed class MasterCatalogDbContext(DbContextOptions<MasterCatalogDbContext> options) : DbContext(options)
{
    public DbSet<MasterProduct> MasterProducts => Set<MasterProduct>();
    public DbSet<RelationalPriceHistoryRow> RelationalPriceHistory => Set<RelationalPriceHistoryRow>();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.Entity<MasterProduct>(entity =>
        {
            entity.ToTable("master_products");
            entity.HasKey(x => x.Sku);
            entity.Property(x => x.Sku).HasColumnName("sku").HasMaxLength(64).IsRequired();
            entity.Property(x => x.Name).HasColumnName("name").HasMaxLength(200).IsRequired();
            entity.Property(x => x.Currency).HasColumnName("currency").HasMaxLength(8).IsRequired();
            entity.Property(x => x.CurrentPrice).HasColumnName("current_price").HasPrecision(18, 4);
            entity.Property(x => x.UpdatedAt).HasColumnName("updated_at");
            entity.Property(x => x.Version).HasColumnName("version").IsConcurrencyToken();
        });

        modelBuilder.Entity<RelationalPriceHistoryRow>(entity =>
        {
            entity.ToTable("price_history_relational");
            entity.HasKey(x => x.EventId);
            entity.Property(x => x.EventId).HasColumnName("event_id");
            entity.Property(x => x.Sku).HasColumnName("sku").HasMaxLength(64).IsRequired();
            entity.Property(x => x.ChangedAt).HasColumnName("changed_at");
            entity.Property(x => x.OldPrice).HasColumnName("old_price").HasPrecision(18, 4);
            entity.Property(x => x.NewPrice).HasColumnName("new_price").HasPrecision(18, 4);
            entity.Property(x => x.Currency).HasColumnName("currency").HasMaxLength(8).IsRequired();
            entity.Property(x => x.Reason).HasColumnName("reason").HasMaxLength(128).IsRequired();
            entity.Property(x => x.Source).HasColumnName("source").HasMaxLength(128).IsRequired();
            entity.Property(x => x.TtlSeconds).HasColumnName("ttl_seconds");

            entity.HasIndex(x => new { x.Sku, x.ChangedAt })
                .IsDescending(false, true)
                .HasDatabaseName("ix_price_history_rel_sku_changed_at");
        });
    }
}
