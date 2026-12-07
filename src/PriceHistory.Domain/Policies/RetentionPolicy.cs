namespace PriceHistory.Domain.Policies;

/// <summary>
/// Defines TTL retention rules for price history events.
/// Cassandra enforces this natively per-row or via table default_time_to_live.
/// </summary>
public sealed class RetentionPolicy
{
    public const int DefaultTtlSeconds = 90 * 24 * 60 * 60; // 90 days = 7,776,000 seconds

    public int TtlSeconds { get; }

    public RetentionPolicy(int ttlSeconds = DefaultTtlSeconds)
    {
        if (ttlSeconds <= 0)
        {
            throw new ArgumentOutOfRangeException(nameof(ttlSeconds), "TTL must be greater than zero seconds.");
        }

        TtlSeconds = ttlSeconds;
    }

    public DateTimeOffset CalculateExpiresAt(DateTimeOffset createdAt) =>
        createdAt.AddSeconds(TtlSeconds);

    public bool IsExpired(DateTimeOffset createdAt, int? overrideTtlSeconds, DateTimeOffset now)
    {
        var effectiveTtl = overrideTtlSeconds is > 0 ? overrideTtlSeconds.Value : TtlSeconds;
        return createdAt.AddSeconds(effectiveTtl) <= now;
    }
}
