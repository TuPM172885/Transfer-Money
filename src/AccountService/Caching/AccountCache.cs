using System.Text.Json;
using StackExchange.Redis;
using TransferMoney.AccountService.Api;

namespace TransferMoney.AccountService.Caching;

/// <summary>
/// Cache-aside for <c>GET /api/accounts/{id}</c> (docs/PLAN.md section 6): key <c>account:{id}</c>, JSON, TTL 60s.
/// Only Account Service reads, writes or deletes these keys.
/// </summary>
/// <remarks>
/// <para><b>The cache is an optimisation, never a dependency.</b> Every method swallows Redis errors (logs a Warning)
/// so a Redis outage only costs a DB read: GET falls back to Postgres, and a Kafka handler never fails (or retries,
/// or ends in the DLQ) because a cache delete did not work.</para>
/// <para><b>Why evict AFTER the commit, not before?</b> If we deleted the key before the commit, a GET arriving
/// between the delete and the commit would read the OLD balance from Postgres (the new one is not visible yet) and
/// put it back in the cache, where it would stay for the full TTL. Deleting after the commit means the next miss
/// can only read the committed balance.</para>
/// <para><b>Small stale window that remains:</b> a GET that read the DB just before the commit can still SET its
/// old value just after our delete (read old -> commit -> delete -> set old). And if the delete itself fails
/// (Redis down), the old value stays. Both are bounded by the 60s TTL, which is why the TTL is short. Balances that
/// matter for money (the debit check) are never read from the cache: they come from the conditional UPDATE in
/// Postgres (ADR 0002). The cache only feeds the UI.</para>
/// </remarks>
public sealed class AccountCache(IConnectionMultiplexer redis, ILogger<AccountCache> logger)
{
    public static readonly TimeSpan Ttl = TimeSpan.FromSeconds(60);

    private static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web);

    private static RedisKey KeyOf(Guid accountId) => $"account:{accountId:D}";

    /// <summary>The cached account, or null on a miss or when Redis is unavailable.</summary>
    public async Task<AccountResponse?> GetAsync(Guid accountId)
    {
        try
        {
            var value = await redis.GetDatabase().StringGetAsync(KeyOf(accountId));
            return value.IsNullOrEmpty ? null : JsonSerializer.Deserialize<AccountResponse>(value.ToString(), Json);
        }
        catch (Exception ex) when (RedisFailures.IsRedisFailure(ex) || ex is JsonException)
        {
            logger.LogWarning(ex, "Account cache read failed for {AccountId}, falling back to the DB", accountId);
            return null;
        }
    }

    public async Task SetAsync(AccountResponse account)
    {
        try
        {
            await redis.GetDatabase().StringSetAsync(KeyOf(account.Id), JsonSerializer.Serialize(account, Json), Ttl);
        }
        catch (Exception ex) when (RedisFailures.IsRedisFailure(ex))
        {
            logger.LogWarning(ex, "Account cache write failed for {AccountId}", account.Id);
        }
    }

    /// <summary>Call right AFTER a DB commit that changed the balance of <paramref name="accountId"/>.</summary>
    public async Task EvictAsync(Guid accountId)
    {
        try
        {
            await redis.GetDatabase().KeyDeleteAsync(KeyOf(accountId));
        }
        catch (Exception ex) when (RedisFailures.IsRedisFailure(ex))
        {
            logger.LogWarning(ex, "Account cache eviction failed for {AccountId}: may be stale for up to {Ttl}", accountId, Ttl);
        }
    }
}
