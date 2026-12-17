using StackExchange.Redis;

namespace TransferMoney.TransferService.Idempotency;

/// <summary>Recognises every exception StackExchange.Redis throws when Redis is unavailable or misbehaves.</summary>
/// <remarks>
/// Gotcha: <see cref="RedisTimeoutException"/> derives from <see cref="TimeoutException"/> and
/// <see cref="RedisCommandException"/> from <see cref="Exception"/>; neither is a <see cref="RedisException"/>.
/// A plain <c>catch (RedisException)</c> therefore misses timeouts (hung Redis, black-holed network).
/// </remarks>
public static class RedisFailures
{
    public static bool IsRedisFailure(Exception ex) =>
        ex is RedisException or RedisTimeoutException or RedisCommandException;
}
