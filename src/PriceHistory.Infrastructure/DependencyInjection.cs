using Cassandra;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using OpenTelemetry.Metrics;
using OpenTelemetry.Resources;
using OpenTelemetry.Trace;
using PriceHistory.Domain.Abstractions;
using PriceHistory.Domain.Policies;
using PriceHistory.Infrastructure.Persistence.Cassandra;
using PriceHistory.Infrastructure.Persistence.InMemory;
using PriceHistory.Infrastructure.Persistence.Postgres;
using PriceHistory.Infrastructure.Pipeline;
using PriceHistory.Infrastructure.Telemetry;

namespace PriceHistory.Infrastructure;

public static class DependencyInjection
{
    public static IServiceCollection AddPriceHistoryInfrastructure(
        this IServiceCollection services,
        IConfiguration configuration)
    {
        services.AddSingleton(TimeProvider.System);
        services.AddSingleton<PriceHistoryMetrics>();

        services.Configure<CassandraOptions>(configuration.GetSection(CassandraOptions.SectionName));
        services.Configure<IngestionPipelineOptions>(configuration.GetSection(IngestionPipelineOptions.SectionName));

        var cassandraOptions = configuration.GetSection(CassandraOptions.SectionName).Get<CassandraOptions>()
            ?? new CassandraOptions();

        services.AddSingleton(new RetentionPolicy(cassandraOptions.DefaultTtlSeconds));

        var postgresConn = configuration.GetConnectionString("Postgres");
        if (!string.IsNullOrWhiteSpace(postgresConn))
        {
            services.AddDbContextFactory<MasterCatalogDbContext>(options =>
                options.UseNpgsql(postgresConn));
            services.AddScoped(sp =>
                sp.GetRequiredService<IDbContextFactory<MasterCatalogDbContext>>().CreateDbContext());
        }
        else
        {
            var inMemoryDbName = $"MasterCatalog_{Guid.NewGuid():N}";
            services.AddDbContextFactory<MasterCatalogDbContext>(options =>
                options.UseInMemoryDatabase(inMemoryDbName));
            services.AddScoped(sp =>
                sp.GetRequiredService<IDbContextFactory<MasterCatalogDbContext>>().CreateDbContext());
        }

        services.AddScoped<IMasterProductRepository, PostgresMasterProductRepository>();
        services.AddSingleton<IRelationalPriceHistoryStore, PostgresRelationalPriceHistoryStore>();

        if (!cassandraOptions.UseInMemoryFallback)
        {
            services.AddSingleton<IPriceHistoryStore>(sp =>
            {
                var opts = sp.GetRequiredService<IOptions<CassandraOptions>>();
                var logger = sp.GetRequiredService<ILogger<CassandraPriceHistoryStore>>();
                try
                {
                    var cluster = Cluster.Builder()
                        .AddContactPoints(opts.Value.ContactPoints)
                        .WithPort(opts.Value.Port)
                        .Build();
                    var session = cluster.Connect(opts.Value.Keyspace);
                    return new CassandraPriceHistoryStore(
                        session,
                        sp.GetRequiredService<RetentionPolicy>(),
                        opts);
                }
                catch (Exception ex)
                {
                    logger.LogWarning(
                        ex,
                        "Could not connect to Apache Cassandra at {ContactPoints}:{Port}. Falling back to InMemoryPartitionedPriceHistoryStore.",
                        string.Join(",", opts.Value.ContactPoints),
                        opts.Value.Port);

                    return new InMemoryPartitionedPriceHistoryStore(
                        sp.GetRequiredService<RetentionPolicy>(),
                        sp.GetRequiredService<TimeProvider>());
                }
            });
        }
        else
        {
            services.AddSingleton<IPriceHistoryStore, InMemoryPartitionedPriceHistoryStore>();
        }

        services.AddSingleton<BoundedPriceIngestionPipeline>();
        services.AddSingleton<IIngestionPipeline>(sp => sp.GetRequiredService<BoundedPriceIngestionPipeline>());
        services.AddHostedService(sp => sp.GetRequiredService<BoundedPriceIngestionPipeline>());

        services.AddOpenTelemetry()
            .ConfigureResource(r => r.AddService("product-price-history-cassandra"))
            .WithMetrics(m => m
                .AddMeter(PriceHistoryMetrics.MeterName)
                .AddRuntimeInstrumentation())
            .WithTracing(t => t
                .AddSource(PriceHistoryMetrics.ActivitySourceName));

        return services;
    }
}
