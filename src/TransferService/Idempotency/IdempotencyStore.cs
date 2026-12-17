using System.Text.Json;
using StackExchange.Redis;
using TransferMoney.TransferService.Api;

namespace TransferMoney.TransferService.Idempotency;

/// <summary>What Redis holds under <c>idem:transfer:{key}</c> (JSON).</summary>
public sealed record IdempotencyRecord(
    string State,
    string RequestHash,
    Guid? TransferId = null,
    int? Status = null,
    string? Location = null,
    TransferAcceptedResponse? Body = null)
{
    public const string InProgress = "in-progress";
    public const string Completed = "completed";
}

public enum IdempotencyOutcome
{
    /// <summary>We own the key now: do the work, then call CompleteAsync (or ReleaseAsync on failure).</summary>
    Started,
    /// <summary>Same key, same payload, already done: answer with the stored response.</summary>
    Replay,
    /// <summary>Same key, same payload, another request is still working on it (or crashed after its commit).</summary>
    InProgress,
    /// <summary>Same key, different payload: client bug, refuse.</summary>
    PayloadMismatch,
}

public sealed record IdempotencyResult(IdempotencyOutcome Outcome, IdempotencyRecord? Record = null);

/// <summary>
/// Idempotency key of <c>POST /api/transfers</c> (docs/PLAN.md section 6), stored in Redis with a 24h TTL.
/// </summary>
/// <remarks>
/// <para><b>Why:</b> a client that times out does not know whether its transfer was created. Retrying with the same
/// <c>Idempotency-Key</c> must not move the money twice: the first request creates the transfer, every retry gets the
/// same 202 + transferId back.</para>
/// <para><b>Best-effort front guard, not the source of truth.</b> Redis is outside the DB transaction, so the
/// "claim key -> commit transfer -> mark completed" steps are not atomic. Crash windows:
/// <list type="bullet">
/// <item>crash before the commit: the key stays "in-progress" until its TTL; no transfer exists. Retries get 409.
/// (On a normal exception we delete the key instead, so the client can retry at once.)</item>
/// <item>crash after the commit but before CompleteAsync: the transfer exists, the key stays "in-progress".
/// Retries get 409, never a second transfer. This is why the in-progress claim also lives 24h: a short lease that
/// expired here would let the retry create a duplicate.</item>
/// </list>
/// Redis can also lose keys (no persistence, failover, eviction under memory pressure). A guarantee that survives
/// all of that needs the key in Postgres, e.g. a unique <c>transfers.idempotency_key</c> column written in the same
/// transaction. Downstream the saga is already protected by the inbox + ledger unique index (ADR 0002/0003): those
/// stop a single transfer from being debited twice, but only the idempotency key stops a retried HTTP request
/// from creating a SECOND transfer.</para>
/// </remarks>
public sealed class IdempotencyStore(IConnectionMultiplexer redis, ILogger<IdempotencyStore> logger)
{
    public static readonly TimeSpan Ttl = TimeSpan.FromHours(24);

    private static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web);

    private static RedisKey KeyOf(string idempotencyKey) => $"idem:transfer:{idempotencyKey}";

    /// <summary>
    /// <c>SET idem:transfer:{key} {in-progress} NX EX 86400</c>: only one request can claim a key.
    /// Throws a Redis exception (see <see cref="RedisFailures"/>, timeouts included) when Redis is unreachable:
    /// the caller fails closed.
    /// </summary>
    public async Task<IdempotencyResult> TryBeginAsync(string idempotencyKey, string requestHash)
    {
        var db = redis.GetDatabase();
        var key = KeyOf(idempotencyKey);
        var claim = Serialize(new IdempotencyRecord(IdempotencyRecord.InProgress, requestHash));

        if (await db.StringSetAsync(key, claim, Ttl, When.NotExists))
        {
            return new IdempotencyResult(IdempotencyOutcome.Started);
        }

        var existing = await db.StringGetAsync(key);
        if (existing.IsNullOrEmpty)
        {
            // Expired or released between our SET and GET: tell the client to retry rather than loop here.
            return new IdempotencyResult(IdempotencyOutcome.InProgress);
        }

        IdempotencyRecord? record;
        try
        {
            record = JsonSerializer.Deserialize<IdempotencyRecord>(existing.ToString(), Json);
        }
        catch (JsonException ex)
        {
            record = null;
            logger.LogWarning(ex, "Unreadable value under Idempotency-Key {Key}; treating it as in-progress", idempotencyKey);
        }

        if (record is null)
        {
            // Corrupt or foreign value: we cannot tell whether a transfer exists, so answer 409 (never a duplicate).
            return new IdempotencyResult(IdempotencyOutcome.InProgress);
        }

        if (record.RequestHash != requestHash)
        {
            return new IdempotencyResult(IdempotencyOutcome.PayloadMismatch, record);
        }

        return record.State == IdempotencyRecord.Completed
            ? new IdempotencyResult(IdempotencyOutcome.Replay, record)
            : new IdempotencyResult(IdempotencyOutcome.InProgress, record);
    }

    /// <summary>After the DB commit: overwrite the claim with the response to replay (fresh 24h TTL).</summary>
    public Task CompleteAsync(string idempotencyKey, IdempotencyRecord completed) =>
        redis.GetDatabase().StringSetAsync(KeyOf(idempotencyKey), Serialize(completed), Ttl);

    /// <summary>Work failed before the commit: free the key so the client can retry with it.</summary>
    public Task ReleaseAsync(string idempotencyKey) =>
        redis.GetDatabase().KeyDeleteAsync(KeyOf(idempotencyKey));

    private static string Serialize(IdempotencyRecord record) => JsonSerializer.Serialize(record, Json);
}
