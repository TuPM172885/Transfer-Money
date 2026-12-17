using Confluent.Kafka;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using TransferMoney.Shared.Kafka;

namespace TransferMoney.Shared.Outbox;

/// <summary>
/// Background "relay" that sends the rows of <c>outbox_messages</c> to Kafka and marks them as sent.
/// One per service, registered by <see cref="OutboxServiceCollectionExtensions.AddOutbox{TDbContext}"/>.
/// </summary>
/// <remarks>
/// <para><b>Delivery: at-least-once.</b> The row is marked <c>sent_at</c> only after the broker acknowledged the
/// message. If the app crashes between the ack and the commit of <c>sent_at</c>, the row is sent again after the
/// restart: a duplicate in Kafka with the same <c>eventId</c>. That is why every consumer deduplicates with
/// <c>processed_messages</c> (see <c>IInbox</c>). The producer's idempotence only removes duplicates caused by its
/// own internal retries, not by a restart of our process.</para>
/// <para><b>Why <c>FOR UPDATE SKIP LOCKED</c>:</b> if two instances of the service run, both publishers poll the
/// same table. <c>FOR UPDATE</c> locks the selected rows until our transaction ends; <c>SKIP LOCKED</c> makes the
/// other instance skip those rows instead of waiting for them (or sending them a second time).
/// Caveat: two instances can then send different batches at the same time, so strict per-key order across
/// batches only holds with one publisher per database (the normal setup here; see ADR 0003, open issues).</para>
/// <para><b>Why stop the batch at the first failure:</b> rows are sent in <c>id</c> order, which is the order the
/// events were written. If row 5 fails and we went on with row 6, an event for the same key (e.g. two debits of one
/// account) could reach Kafka before an earlier one, breaking the per-key order consumers rely on. So we stop,
/// commit what was already sent, and retry from the failed row after a backoff.</para>
/// <para><b>A row that keeps failing is never skipped</b> (skipping would lose the event or break the order).
/// It is retried forever with backoff; from <see cref="CriticalAttempts"/> attempts on, every failure is logged at
/// Critical so a human looks at it.</para>
/// </remarks>
public sealed class OutboxPublisher<TDbContext>(
    IServiceScopeFactory scopeFactory,
    IRawKafkaProducer producer,
    OutboxSignal signal,
    ILogger<OutboxPublisher<TDbContext>> logger) : BackgroundService
    where TDbContext : DbContext
{
    private const int BatchSize = 100;
    private const int CriticalAttempts = 10;
    private const int MaxErrorLength = 2000;
    private static readonly TimeSpan PollInterval = TimeSpan.FromMilliseconds(500);
    private static readonly TimeSpan MinBackoff = TimeSpan.FromSeconds(1);
    private static readonly TimeSpan MaxBackoff = TimeSpan.FromSeconds(30);
    private static readonly TimeSpan CleanupInterval = TimeSpan.FromHours(1); // ADR 0003 section 2.6
    private static readonly TimeSpan Retention = TimeSpan.FromDays(7);

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        logger.LogInformation("Outbox publisher for {DbContext} started", typeof(TDbContext).Name);

        var backoff = TimeSpan.Zero;
        var nextCleanup = DateTimeOffset.UtcNow; // first cleanup right at startup

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                if (DateTimeOffset.UtcNow >= nextCleanup)
                {
                    await DeleteOldSentRowsAsync(stoppingToken);
                    nextCleanup = DateTimeOffset.UtcNow + CleanupInterval;
                }

                var batch = await PublishBatchAsync(stoppingToken);
                if (batch.Failed)
                {
                    backoff = NextBackoff(backoff);
                    await Task.Delay(backoff, stoppingToken);
                    continue;
                }

                backoff = TimeSpan.Zero;
                if (batch.Sent == BatchSize)
                {
                    continue; // probably more waiting: no pause
                }

                // Wake up as soon as a transaction with outbox rows commits, or poll every 500 ms
                // (rows written by another process, or a signal that was missed).
                await signal.WaitAsync(PollInterval, stoppingToken);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex)
            {
                // E.g. Postgres unreachable. Nothing new was marked as sent, so nothing is lost: try again later.
                backoff = NextBackoff(backoff);
                logger.LogError(ex, "Outbox publisher for {DbContext} failed; retrying in {Delay}", typeof(TDbContext).Name, backoff);
                try
                {
                    await Task.Delay(backoff, stoppingToken);
                }
                catch (OperationCanceledException)
                {
                    break;
                }
            }
        }

        logger.LogInformation("Outbox publisher for {DbContext} stopped", typeof(TDbContext).Name);
    }

    private async Task<(int Sent, bool Failed)> PublishBatchAsync(CancellationToken ct)
    {
        await using var scope = scopeFactory.CreateAsyncScope();
        var db = scope.ServiceProvider.GetRequiredService<TDbContext>();

        // The transaction holds the row locks while we send. It stays open for at most one producer
        // delivery timeout (MessageTimeoutMs = 15 s) when Kafka is down, because the batch stops at the first failure.
        await using var tx = await db.Database.BeginTransactionAsync(ct);

        var rows = await db.Set<OutboxMessage>()
            .FromSql($"""
                SELECT * FROM outbox_messages
                WHERE sent_at IS NULL
                ORDER BY id
                LIMIT {BatchSize}
                FOR UPDATE SKIP LOCKED
                """)
            .ToListAsync(ct);

        if (rows.Count == 0)
        {
            await tx.CommitAsync(ct);
            return (0, false);
        }

        var sent = 0;
        var failed = false;
        foreach (var row in rows)
        {
            try
            {
                // Awaited one by one: simple, and the next row is only sent after the previous one is stored
                // in Kafka, so the order of the table is the order on each partition.
                await producer.ProduceAsync(row.Topic, row.MessageKey, row.Payload, row.EventType, ct);
                row.SentAt = DateTimeOffset.UtcNow;
                sent++;
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                // Shutting down: rows sent so far are marked below; this one stays unsent and is sent again
                // after the restart (it may have reached Kafka anyway: at-least-once).
                break;
            }
            catch (Exception ex)
            {
                row.Attempts++;
                row.LastError = ex.Message.Length > MaxErrorLength ? ex.Message[..MaxErrorLength] : ex.Message;
                LogFailure(row, IsBrokerUnavailable(ex));
                failed = true;
                break;
            }
        }

        // Commit even after a failure: sent_at of the rows already acknowledged by Kafka must be kept (otherwise
        // they are sent twice), and attempts/last_error of the failed row are saved.
        // CancellationToken.None: this must also happen during shutdown, for the same reason.
        await db.SaveChangesAsync(CancellationToken.None);
        await tx.CommitAsync(CancellationToken.None);

        if (sent > 0)
        {
            logger.LogInformation("Outbox: published {Count} message(s)", sent);
        }

        return (sent, failed);
    }

    /// <summary>
    /// Broker availability problems (broker down, network, timeout). They are expected during a Kafka outage
    /// (experiment 4) and heal by themselves, so they must not look like a poison row.
    /// </summary>
    private static bool IsBrokerUnavailable(Exception ex) =>
        ex is KafkaException { Error: { IsFatal: false } error } &&
        error.Code is ErrorCode.Local_MsgTimedOut or ErrorCode.Local_Transport or ErrorCode.Local_AllBrokersDown
            or ErrorCode.Local_TimedOut or ErrorCode.Local_QueueFull or ErrorCode.BrokerNotAvailable
            or ErrorCode.NetworkException or ErrorCode.RequestTimedOut or ErrorCode.LeaderNotAvailable
            or ErrorCode.NotLeaderForPartition;

    private void LogFailure(OutboxMessage row, bool brokerUnavailable)
    {
        // attempts/last_error are always recorded, but only non-transient errors escalate to Critical:
        // a normal Kafka outage (experiment 4) can easily exceed 10 attempts and is not a poison row.
        if (row.Attempts >= CriticalAttempts && !brokerUnavailable)
        {
            // Not skipped on purpose (order + no lost events): someone has to fix the cause (topic missing, ...).
            logger.LogCritical(
                "Outbox row {Id} ({EventType} {EventId}) to {Topic} still failing after {Attempts} attempts: {Error}. " +
                "The outbox is blocked until it succeeds",
                row.Id, row.EventType, row.EventId, row.Topic, row.Attempts, row.LastError);
        }
        else
        {
            logger.LogWarning(
                "Outbox: sending {EventType} {EventId} (row {Id}) to {Topic} failed, attempt {Attempts}: {Error}. " +
                "Stopping this batch to keep the order",
                row.EventType, row.EventId, row.Id, row.Topic, row.Attempts, row.LastError);
        }
    }

    private async Task DeleteOldSentRowsAsync(CancellationToken ct)
    {
        await using var scope = scopeFactory.CreateAsyncScope();
        var db = scope.ServiceProvider.GetRequiredService<TDbContext>();

        var cutoff = DateTimeOffset.UtcNow - Retention;
        var deleted = await db.Database.ExecuteSqlAsync(
            $"DELETE FROM outbox_messages WHERE sent_at IS NOT NULL AND sent_at < {cutoff}", ct);

        if (deleted > 0)
        {
            logger.LogInformation("Outbox: deleted {Count} row(s) sent before {Cutoff}", deleted, cutoff);
        }
    }

    /// <summary>1 s, 2 s, 4 s, ... capped at 30 s.</summary>
    private static TimeSpan NextBackoff(TimeSpan current) =>
        current < MinBackoff ? MinBackoff : TimeSpan.FromTicks(Math.Min(current.Ticks * 2, MaxBackoff.Ticks));
}
