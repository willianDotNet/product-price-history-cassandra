using System.Threading.Channels;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using PriceHistory.Domain.Abstractions;
using PriceHistory.Domain.Models;
using PriceHistory.Infrastructure.Persistence.Cassandra;
using PriceHistory.Infrastructure.Telemetry;

namespace PriceHistory.Infrastructure.Pipeline;

/// <summary>
/// Bounded System.Threading.Channels ingestion pipeline with explicit backpressure,
/// micro-batching, and reusable buffer pooling to minimize Gen0/Gen2 GC pressure.
/// </summary>
public sealed class BoundedPriceIngestionPipeline : BackgroundService, IIngestionPipeline
{
    private readonly Channel<PriceEventIngestItem> _channel;
    private readonly IPriceHistoryStore _historyStore;
    private readonly PriceHistoryMetrics _metrics;
    private readonly ILogger<BoundedPriceIngestionPipeline> _logger;
    private readonly int _capacity;
    private readonly int _batchSize;
    private readonly TimeSpan _flushInterval;

    private long _totalEnqueued;
    private long _totalPersisted;
    private long _totalDropped;
    private long _backpressureWaitCount;
    private long _batchFlushCount;
    private int _currentQueueDepth;
    private int _peakQueueDepth;

    private readonly SemaphoreSlim _flushSignal = new(1, 1);

    public BoundedPriceIngestionPipeline(
        IPriceHistoryStore historyStore,
        PriceHistoryMetrics metrics,
        IOptions<IngestionPipelineOptions> options,
        ILogger<BoundedPriceIngestionPipeline> logger)
    {
        _historyStore = historyStore;
        _metrics = metrics;
        _logger = logger;

        var cfg = options.Value;
        _capacity = Math.Max(1, cfg.ChannelCapacity);
        _batchSize = Math.Max(1, cfg.BatchSize);
        _flushInterval = TimeSpan.FromMilliseconds(Math.Max(10, cfg.FlushIntervalMs));

        _channel = Channel.CreateBounded<PriceEventIngestItem>(new BoundedChannelOptions(_capacity)
        {
            FullMode = BoundedChannelFullMode.Wait,
            SingleReader = true,
            SingleWriter = false,
            AllowSynchronousContinuations = false
        });
    }

    public async ValueTask<bool> EnqueueAsync(
        PriceEventIngestItem item,
        CancellationToken cancellationToken = default)
    {
        if (_channel.Writer.TryWrite(item))
        {
            RecordAccepted();
            return true;
        }

        // Channel is full: apply backpressure and record the wait event.
        Interlocked.Increment(ref _backpressureWaitCount);
        _metrics.BackpressureWaits.Add(1);

        await _channel.Writer.WriteAsync(item, cancellationToken);
        RecordAccepted();
        return true;
    }

    public async Task<IngestionBatchResult> EnqueueBatchAsync(
        IReadOnlyList<PriceEventIngestItem> items,
        bool rejectOnFull = false,
        CancellationToken cancellationToken = default)
    {
        var accepted = 0;
        var rejected = 0;
        var waits = 0;

        for (var i = 0; i < items.Count; i++)
        {
            var item = items[i];
            if (_channel.Writer.TryWrite(item))
            {
                RecordAccepted();
                accepted++;
                continue;
            }

            if (rejectOnFull)
            {
                Interlocked.Increment(ref _totalDropped);
                _metrics.EventsDropped.Add(1);
                rejected++;
                continue;
            }

            Interlocked.Increment(ref _backpressureWaitCount);
            _metrics.BackpressureWaits.Add(1);
            waits++;

            await _channel.Writer.WriteAsync(item, cancellationToken);
            RecordAccepted();
            accepted++;
        }

        return new IngestionBatchResult(
            AcceptedCount: accepted,
            RejectedCount: rejected,
            BackpressureWaitCount: waits,
            QueueDepthAfterEnqueue: Volatile.Read(ref _currentQueueDepth));
    }

    public async Task FlushAsync(CancellationToken cancellationToken = default)
    {
        await _flushSignal.WaitAsync(cancellationToken);
        try
        {
            var batch = new List<PriceEventIngestItem>(_batchSize);
            while (_channel.Reader.TryRead(out var item))
            {
                Interlocked.Decrement(ref _currentQueueDepth);
                batch.Add(item);
                if (batch.Count >= _batchSize)
                {
                    await PersistBatchAsync(batch, cancellationToken);
                    batch.Clear();
                }
            }

            if (batch.Count > 0)
            {
                await PersistBatchAsync(batch, cancellationToken);
                batch.Clear();
            }
        }
        finally
        {
            _flushSignal.Release();
        }
    }

    public BackpressureStats GetStats() => new(
        TotalEnqueued: Interlocked.Read(ref _totalEnqueued),
        TotalPersisted: Interlocked.Read(ref _totalPersisted),
        TotalDropped: Interlocked.Read(ref _totalDropped),
        BackpressureWaitCount: Interlocked.Read(ref _backpressureWaitCount),
        BatchFlushCount: Interlocked.Read(ref _batchFlushCount),
        CurrentQueueDepth: Volatile.Read(ref _currentQueueDepth),
        PeakQueueDepth: Volatile.Read(ref _peakQueueDepth),
        ChannelCapacity: _capacity,
        Gen0Collections: GC.CollectionCount(0),
        Gen1Collections: GC.CollectionCount(1),
        Gen2Collections: GC.CollectionCount(2),
        ManagedHeapBytes: GC.GetTotalMemory(forceFullCollection: false),
        TotalAllocatedBytes: GC.GetTotalAllocatedBytes(precise: false));

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        // Single reusable buffer on the reader thread avoids repeated List<T> heap allocations.
        var buffer = new List<PriceEventIngestItem>(_batchSize);

        try
        {
            while (!stoppingToken.IsCancellationRequested)
            {
                if (!await _channel.Reader.WaitToReadAsync(stoppingToken))
                {
                    break;
                }

                await _flushSignal.WaitAsync(stoppingToken);
                try
                {
                    var deadline = DateTime.UtcNow.Add(_flushInterval);
                    while (buffer.Count < _batchSize && DateTime.UtcNow < deadline)
                    {
                        if (_channel.Reader.TryRead(out var item))
                        {
                            Interlocked.Decrement(ref _currentQueueDepth);
                            buffer.Add(item);
                        }
                        else
                        {
                            break;
                        }
                    }

                    if (buffer.Count > 0)
                    {
                        await PersistBatchAsync(buffer, stoppingToken);
                        buffer.Clear();
                    }
                }
                finally
                {
                    _flushSignal.Release();
                }
            }
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
            // Drain remaining items on graceful shutdown
            await DrainRemainingAsync(buffer);
        }
    }

    private async Task DrainRemainingAsync(List<PriceEventIngestItem> buffer)
    {
        buffer.Clear();
        while (_channel.Reader.TryRead(out var item))
        {
            Interlocked.Decrement(ref _currentQueueDepth);
            buffer.Add(item);
            if (buffer.Count >= _batchSize)
            {
                await PersistBatchAsync(buffer, CancellationToken.None);
                buffer.Clear();
            }
        }

        if (buffer.Count > 0)
        {
            await PersistBatchAsync(buffer, CancellationToken.None);
            buffer.Clear();
        }
    }

    private async Task PersistBatchAsync(List<PriceEventIngestItem> batch, CancellationToken cancellationToken)
    {
        using var activity = _metrics.ActivitySource.StartActivity("ingestion.flush_batch");
        activity?.SetTag("batch.size", batch.Count);
        activity?.SetTag("store.name", _historyStore.StoreName);

        try
        {
            await _historyStore.AppendBatchAsync(batch, cancellationToken);
            Interlocked.Add(ref _totalPersisted, batch.Count);
            Interlocked.Increment(ref _batchFlushCount);

            _metrics.EventsPersisted.Add(batch.Count);
            _metrics.BatchesFlushed.Add(1);
            _metrics.BatchSize.Record(batch.Count);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            _logger.LogError(ex, "Failed to persist batch of {Count} price events to {Store}.", batch.Count, _historyStore.StoreName);
            throw;
        }
    }

    private void RecordAccepted()
    {
        Interlocked.Increment(ref _totalEnqueued);
        _metrics.EventsEnqueued.Add(1);
        var depth = Interlocked.Increment(ref _currentQueueDepth);

        int observedPeak;
        while (depth > (observedPeak = Volatile.Read(ref _peakQueueDepth)))
        {
            if (Interlocked.CompareExchange(ref _peakQueueDepth, depth, observedPeak) == observedPeak)
            {
                break;
            }
        }
    }
}
