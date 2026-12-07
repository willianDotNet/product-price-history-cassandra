using System.Diagnostics;
using System.Diagnostics.Metrics;

namespace PriceHistory.Infrastructure.Telemetry;

public sealed class PriceHistoryMetrics : IDisposable
{
    public const string MeterName = "PriceHistory.Pipeline";
    public const string ActivitySourceName = "PriceHistory.Tracing";

    private readonly Meter _meter;

    public ActivitySource ActivitySource { get; }
    public Counter<long> EventsEnqueued { get; }
    public Counter<long> EventsPersisted { get; }
    public Counter<long> EventsDropped { get; }
    public Counter<long> BackpressureWaits { get; }
    public Counter<long> BatchesFlushed { get; }
    public Histogram<int> BatchSize { get; }
    public Histogram<double> QueryDurationMs { get; }

    public PriceHistoryMetrics()
    {
        _meter = new Meter(MeterName, "1.0.0");
        ActivitySource = new ActivitySource(ActivitySourceName, "1.0.0");

        EventsEnqueued = _meter.CreateCounter<long>(
            "price_history.ingestion.enqueued",
            unit: "{events}",
            description: "Total price change events accepted into the bounded channel.");

        EventsPersisted = _meter.CreateCounter<long>(
            "price_history.ingestion.persisted",
            unit: "{events}",
            description: "Total price change events persisted to the partitioned history store.");

        EventsDropped = _meter.CreateCounter<long>(
            "price_history.ingestion.dropped",
            unit: "{events}",
            description: "Total events rejected/dropped due to channel saturation.");

        BackpressureWaits = _meter.CreateCounter<long>(
            "price_history.ingestion.backpressure_waits",
            unit: "{waits}",
            description: "Number of times producers waited on a full bounded channel.");

        BatchesFlushed = _meter.CreateCounter<long>(
            "price_history.ingestion.batches_flushed",
            unit: "{batches}",
            description: "Number of micro-batches flushed to the history store.");

        BatchSize = _meter.CreateHistogram<int>(
            "price_history.ingestion.batch_size",
            unit: "{events}",
            description: "Distribution of flushed micro-batch sizes.");

        QueryDurationMs = _meter.CreateHistogram<double>(
            "price_history.query.duration_ms",
            unit: "ms",
            description: "Latency of SKU + period price history queries.");

        _meter.CreateObservableGauge(
            "price_history.gc.managed_heap_bytes",
            () => GC.GetTotalMemory(forceFullCollection: false),
            unit: "By",
            description: "Current managed heap size.");

        _meter.CreateObservableGauge(
            "price_history.gc.gen2_collections",
            () => GC.CollectionCount(2),
            unit: "{collections}",
            description: "Cumulative Gen2 GC collections.");
    }

    public void Dispose()
    {
        _meter.Dispose();
        ActivitySource.Dispose();
    }
}
