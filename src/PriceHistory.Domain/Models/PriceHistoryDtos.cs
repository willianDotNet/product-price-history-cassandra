namespace PriceHistory.Domain.Models;

/// <summary>
/// GC/allocation-friendly value-type DTO for high-throughput bounded Channel ingestion.
/// Using readonly record struct avoids heap allocations per queued event.
/// </summary>
public readonly record struct PriceEventIngestItem(
    Guid EventId,
    string Sku,
    DateTimeOffset ChangedAt,
    decimal OldPrice,
    decimal NewPrice,
    string Currency,
    string Reason,
    string Source,
    int TtlSeconds);

/// <summary>
/// Allocation-friendly query result item returned from Cassandra or InMemory fallback.
/// </summary>
public readonly record struct PriceHistoryRecord(
    Guid EventId,
    string Sku,
    string YearMonth,
    DateTimeOffset ChangedAt,
    decimal OldPrice,
    decimal NewPrice,
    string Currency,
    string Reason,
    string Source,
    int TtlSeconds);

public readonly record struct PartitionStats(
    string Sku,
    string YearMonth,
    long EventCount,
    bool ExceedsRecommendedCardinality);

public readonly record struct IngestionBatchResult(
    int AcceptedCount,
    int RejectedCount,
    int BackpressureWaitCount,
    long QueueDepthAfterEnqueue);

public readonly record struct BackpressureStats(
    long TotalEnqueued,
    long TotalPersisted,
    long TotalDropped,
    long BackpressureWaitCount,
    long BatchFlushCount,
    int CurrentQueueDepth,
    int PeakQueueDepth,
    int ChannelCapacity,
    long Gen0Collections,
    long Gen1Collections,
    long Gen2Collections,
    long ManagedHeapBytes,
    long TotalAllocatedBytes);

public sealed record MasterPriceUpdateRequest(
    string Name,
    decimal NewPrice,
    string Currency = "BRL",
    string Reason = "catalog-update",
    string Source = "pricing-api");

public sealed record MasterPriceUpdateResult(
    string Sku,
    decimal PreviousPrice,
    decimal CurrentPrice,
    long Version,
    DateTimeOffset UpdatedAt,
    bool HistoryEventEnqueued);

public sealed record TrafficSimulationRequest(
    int SkuCount = 20,
    int EventsPerSku = 50,
    int ConcurrentWriters = 4,
    int? TtlSeconds = null);

public sealed record TrafficSimulationResult(
    int TotalEventsGenerated,
    int AcceptedCount,
    int RejectedCount,
    long BackpressureWaits,
    double ElapsedMs,
    double ThroughputEventsPerSec,
    long AllocatedBytesDelta,
    BackpressureStats PipelineStats);

public sealed record BenchmarkComparisonRequest(
    int SkuCount = 10,
    int EventsPerSku = 50,
    int QueryIterations = 20);

public sealed record StoreBenchmarkMetrics(
    string StoreName,
    double WriteTotalMs,
    double WriteThroughputEventsPerSec,
    double QueryTotalMs,
    double QueryAvgMs,
    long WriteAllocatedBytes,
    long QueryAllocatedBytes,
    int TotalRowsQueried);

public sealed record BenchmarkComparisonResult(
    int TotalEventsWritten,
    StoreBenchmarkMetrics PartitionedStore,
    StoreBenchmarkMetrics RelationalStore,
    string Observation);
