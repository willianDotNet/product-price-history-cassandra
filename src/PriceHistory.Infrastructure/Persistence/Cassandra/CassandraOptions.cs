namespace PriceHistory.Infrastructure.Persistence.Cassandra;

public sealed class CassandraOptions
{
    public const string SectionName = "Cassandra";

    public string[] ContactPoints { get; set; } = ["localhost"];
    public int Port { get; set; } = 9042;
    public string Keyspace { get; set; } = "price_history";
    public int DefaultTtlSeconds { get; set; } = 7_776_000;
    public bool UseInMemoryFallback { get; set; } = true;
}

public sealed class IngestionPipelineOptions
{
    public const string SectionName = "IngestionPipeline";

    public int ChannelCapacity { get; set; } = 4_096;
    public int BatchSize { get; set; } = 100;
    public int FlushIntervalMs { get; set; } = 150;
}
