using System.Diagnostics;
using Microsoft.EntityFrameworkCore;
using OpenTelemetry.Metrics;
using OpenTelemetry.Trace;
using PriceHistory.Domain.Abstractions;
using PriceHistory.Domain.Models;
using PriceHistory.Domain.Policies;
using PriceHistory.Infrastructure;
using PriceHistory.Infrastructure.Persistence.Postgres;
using PriceHistory.Infrastructure.Telemetry;

var builder = WebApplication.CreateBuilder(args);

builder.Services.AddPriceHistoryInfrastructure(builder.Configuration);
builder.Services.AddOpenTelemetry()
    .WithMetrics(m => m.AddAspNetCoreInstrumentation())
    .WithTracing(t => t.AddAspNetCoreInstrumentation());

var app = builder.Build();

using (var scope = app.Services.CreateScope())
{
    var dbFactory = scope.ServiceProvider.GetRequiredService<IDbContextFactory<MasterCatalogDbContext>>();
    await using var db = await dbFactory.CreateDbContextAsync();
    await db.Database.EnsureCreatedAsync();
}

app.MapGet("/health", (IPriceHistoryStore historyStore, IIngestionPipeline pipeline, MasterCatalogDbContext db) =>
{
    var stats = pipeline.GetStats();
    return Results.Ok(new
    {
        status = "healthy",
        historyStore = historyStore.StoreName,
        masterStore = db.Database.ProviderName,
        queueDepth = stats.CurrentQueueDepth,
        channelCapacity = stats.ChannelCapacity
    });
});

app.MapGet("/api/products/{sku}", async (string sku, IMasterProductRepository repo, CancellationToken ct) =>
{
    var product = await repo.GetBySkuAsync(sku, ct);
    return product is null ? Results.NotFound(new { error = $"SKU '{sku}' not found in master catalog." }) : Results.Ok(product);
});

app.MapPut("/api/products/{sku}/price", async (
    string sku,
    MasterPriceUpdateRequest request,
    IMasterProductRepository repo,
    CancellationToken ct) =>
{
    if (request.NewPrice < 0)
    {
        return Results.BadRequest(new { error = "NewPrice must be non-negative." });
    }

    var result = await repo.UpsertPriceAsync(sku, request, ct);
    return Results.Ok(result);
});

app.MapPost("/api/price-history/batch", async (
    PriceEventIngestItem[] items,
    bool? rejectOnFull,
    IIngestionPipeline pipeline,
    CancellationToken ct) =>
{
    if (items.Length == 0)
    {
        return Results.BadRequest(new { error = "Batch cannot be empty." });
    }

    var result = await pipeline.EnqueueBatchAsync(items, rejectOnFull ?? false, ct);
    if (result.AcceptedCount == 0 && result.RejectedCount > 0)
    {
        return Results.StatusCode(StatusCodes.Status429TooManyRequests);
    }

    return Results.Accepted(value: result);
});

app.MapGet("/api/price-history/{sku}", async (
    string sku,
    DateTimeOffset? from,
    DateTimeOffset? to,
    int? limit,
    IPriceHistoryStore historyStore,
    PriceHistoryMetrics metrics,
    TimeProvider timeProvider,
    CancellationToken ct) =>
{
    var end = to ?? timeProvider.GetUtcNow();
    var start = from ?? end.AddDays(-30);
    var effectiveLimit = Math.Clamp(limit ?? 200, 1, 5_000);

    var sw = Stopwatch.StartNew();
    var records = await historyStore.QueryBySkuAndPeriodAsync(sku, start, end, effectiveLimit, ct);
    sw.Stop();

    metrics.QueryDurationMs.Record(sw.Elapsed.TotalMilliseconds);

    return Results.Ok(new
    {
        sku = sku.Trim().ToUpperInvariant(),
        from = start,
        to = end,
        store = historyStore.StoreName,
        count = records.Count,
        elapsedMs = Math.Round(sw.Elapsed.TotalMilliseconds, 3),
        records
    });
});

app.MapGet("/api/price-history/{sku}/partitions", async (
    string sku,
    IPriceHistoryStore historyStore,
    CancellationToken ct) =>
{
    var stats = await historyStore.GetPartitionStatsAsync(sku, ct);
    return Results.Ok(new
    {
        sku = sku.Trim().ToUpperInvariant(),
        store = historyStore.StoreName,
        partitions = stats
    });
});

app.MapGet("/api/pipeline/stats", (IIngestionPipeline pipeline) => Results.Ok(pipeline.GetStats()));

app.MapPost("/api/simulator/traffic", async (
    TrafficSimulationRequest? request,
    IIngestionPipeline pipeline,
    RetentionPolicy retentionPolicy,
    TimeProvider timeProvider,
    CancellationToken ct) =>
{
    var req = request ?? new TrafficSimulationRequest();
    var skuCount = Math.Clamp(req.SkuCount, 1, 1_000);
    var eventsPerSku = Math.Clamp(req.EventsPerSku, 1, 2_000);
    var writers = Math.Clamp(req.ConcurrentWriters, 1, 32);
    var ttl = req.TtlSeconds is > 0 ? req.TtlSeconds.Value : retentionPolicy.TtlSeconds;

    var baseTime = timeProvider.GetUtcNow();
    var totalEvents = skuCount * eventsPerSku;
    var allocBefore = GC.GetTotalAllocatedBytes(precise: false);
    var sw = Stopwatch.StartNew();

    var accepted = 0;
    var rejected = 0;
    var waits = 0L;

    var skuIndices = Enumerable.Range(0, skuCount).ToArray();
    await Parallel.ForEachAsync(
        skuIndices,
        new ParallelOptions { MaxDegreeOfParallelism = writers, CancellationToken = ct },
        async (skuIdx, token) =>
        {
            var sku = $"SKU-{skuIdx:D5}";
            var batch = new PriceEventIngestItem[eventsPerSku];
            var price = 100.00m + skuIdx;

            for (var i = 0; i < eventsPerSku; i++)
            {
                var nextPrice = Math.Round(price + ((i % 5) - 2) * 1.25m, 2);
                batch[i] = new PriceEventIngestItem(
                    EventId: Guid.NewGuid(),
                    Sku: sku,
                    ChangedAt: baseTime.AddSeconds(-i * 15),
                    OldPrice: price,
                    NewPrice: nextPrice,
                    Currency: "BRL",
                    Reason: "traffic-sim",
                    Source: "simulator",
                    TtlSeconds: ttl);
                price = nextPrice;
            }

            var res = await pipeline.EnqueueBatchAsync(batch, rejectOnFull: false, token);
            Interlocked.Add(ref accepted, res.AcceptedCount);
            Interlocked.Add(ref rejected, res.RejectedCount);
            Interlocked.Add(ref waits, res.BackpressureWaitCount);
        });

    await pipeline.FlushAsync(ct);
    sw.Stop();
    var allocAfter = GC.GetTotalAllocatedBytes(precise: false);

    return Results.Ok(new TrafficSimulationResult(
        TotalEventsGenerated: totalEvents,
        AcceptedCount: accepted,
        RejectedCount: rejected,
        BackpressureWaits: waits,
        ElapsedMs: Math.Round(sw.Elapsed.TotalMilliseconds, 3),
        ThroughputEventsPerSec: sw.Elapsed.TotalSeconds > 0
            ? Math.Round(accepted / sw.Elapsed.TotalSeconds, 2)
            : accepted,
        AllocatedBytesDelta: Math.Max(0, allocAfter - allocBefore),
        PipelineStats: pipeline.GetStats()));
});

app.MapPost("/api/benchmarks/compare", async (
    BenchmarkComparisonRequest? request,
    IPriceHistoryStore partitionedStore,
    IRelationalPriceHistoryStore relationalStore,
    RetentionPolicy retentionPolicy,
    TimeProvider timeProvider,
    CancellationToken ct) =>
{
    var req = request ?? new BenchmarkComparisonRequest();
    var skuCount = Math.Clamp(req.SkuCount, 1, 200);
    var eventsPerSku = Math.Clamp(req.EventsPerSku, 1, 500);
    var queryIterations = Math.Clamp(req.QueryIterations, 1, 200);

    var now = timeProvider.GetUtcNow();
    var events = new List<PriceEventIngestItem>(skuCount * eventsPerSku);
    for (var s = 0; s < skuCount; s++)
    {
        var sku = $"BENCH-{s:D4}";
        for (var e = 0; e < eventsPerSku; e++)
        {
            events.Add(new PriceEventIngestItem(
                EventId: Guid.NewGuid(),
                Sku: sku,
                ChangedAt: now.AddMinutes(-e),
                OldPrice: 50m + e,
                NewPrice: 51m + e,
                Currency: "BRL",
                Reason: "benchmark",
                Source: "benchmark-runner",
                TtlSeconds: retentionPolicy.TtlSeconds));
        }
    }

    var partMetrics = await BenchmarkStoreAsync(
        partitionedStore.StoreName,
        items => partitionedStore.AppendBatchAsync(items, ct),
        (sku, from, to) => partitionedStore.QueryBySkuAndPeriodAsync(sku, from, to, 100, ct),
        events,
        skuCount,
        queryIterations,
        now);

    var relMetrics = await BenchmarkStoreAsync(
        relationalStore.StoreName,
        items => relationalStore.AppendBatchAsync(items, ct),
        (sku, from, to) => relationalStore.QueryBySkuAndPeriodAsync(sku, from, to, 100, ct),
        events,
        skuCount,
        queryIterations,
        now);

    return Results.Ok(new BenchmarkComparisonResult(
        TotalEventsWritten: events.Count,
        PartitionedStore: partMetrics,
        RelationalStore: relMetrics,
        Observation: "Compare write throughput, range-query latency, and heap allocation delta under identical payloads without assuming superiority before measurement."));
});

app.Run();

static async Task<StoreBenchmarkMetrics> BenchmarkStoreAsync(
    string storeName,
    Func<IReadOnlyList<PriceEventIngestItem>, Task> writeFn,
    Func<string, DateTimeOffset, DateTimeOffset, Task<IReadOnlyList<PriceHistoryRecord>>> queryFn,
    List<PriceEventIngestItem> events,
    int skuCount,
    int queryIterations,
    DateTimeOffset now)
{
    var writeAllocBefore = GC.GetAllocatedBytesForCurrentThread();
    var writeSw = Stopwatch.StartNew();
    await writeFn(events);
    writeSw.Stop();
    var writeAllocAfter = GC.GetAllocatedBytesForCurrentThread();

    var queryAllocBefore = GC.GetAllocatedBytesForCurrentThread();
    var querySw = Stopwatch.StartNew();
    var totalRows = 0;
    for (var i = 0; i < queryIterations; i++)
    {
        var sku = $"BENCH-{i % skuCount:D4}";
        var rows = await queryFn(sku, now.AddDays(-7), now.AddMinutes(1));
        totalRows += rows.Count;
    }
    querySw.Stop();
    var queryAllocAfter = GC.GetAllocatedBytesForCurrentThread();

    return new StoreBenchmarkMetrics(
        StoreName: storeName,
        WriteTotalMs: Math.Round(writeSw.Elapsed.TotalMilliseconds, 3),
        WriteThroughputEventsPerSec: writeSw.Elapsed.TotalSeconds > 0
            ? Math.Round(events.Count / writeSw.Elapsed.TotalSeconds, 2)
            : events.Count,
        QueryTotalMs: Math.Round(querySw.Elapsed.TotalMilliseconds, 3),
        QueryAvgMs: Math.Round(querySw.Elapsed.TotalMilliseconds / queryIterations, 3),
        WriteAllocatedBytes: Math.Max(0, writeAllocAfter - writeAllocBefore),
        QueryAllocatedBytes: Math.Max(0, queryAllocAfter - queryAllocBefore),
        TotalRowsQueried: totalRows);
}

public partial class Program;
