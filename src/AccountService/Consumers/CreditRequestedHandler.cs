using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Options;
using TransferMoney.AccountService.Caching;
using TransferMoney.AccountService.Data;
using TransferMoney.AccountService.Experiments;
using TransferMoney.Shared.Contracts;
using TransferMoney.Shared.Inbox;
using TransferMoney.Shared.Kafka;
using TransferMoney.Shared.Outbox;

namespace TransferMoney.AccountService.Consumers;

/// <summary>
/// Step 2 of the saga: credit the destination account.
/// Consumes <c>account.credit-requested</c> (key = toAccountId, published by <see cref="TransferRequestedHandler"/>)
/// and publishes (via the outbox) either <c>account.credited</c>, or — when the destination is missing or not
/// <c>ACTIVE</c> — <c>account.credit-failed</c> + <c>account.refund-requested</c> (compensation, ADR 0004 section 1).
/// Inbox mark, balance UPDATE, ledger row and outbox rows are written in one DB transaction.
/// </summary>
public sealed class CreditRequestedHandler(
    AccountDbContext db,
    IInbox inbox,
    IOutbox outbox,
    AccountCache cache,
    IOptions<ExperimentOptions> experiments,
    ILogger<CreditRequestedHandler> logger) : IKafkaHandler<CreditRequested>
{
    public async Task HandleAsync(CreditRequested evt, KafkaMessageContext context, CancellationToken ct)
    {
        var transferId = evt.CorrelationId;
        var experiment = experiments.Value;

        // EXPERIMENT ONLY (Experiments:ConsumerDelayMs, 0 by default): slow consumer, to build visible lag.
        await experiment.DelayConsumerAsync(ct);

        // EXPERIMENT ONLY (Experiments:FailCreditForAccountId, unset by default): simulate a bug for one destination
        // account so the message goes through in-place retries, the retry topic and finally the DLQ.
        if (experiment.FailCreditForAccountId is { } failFor && failFor == evt.ToAccountId)
        {
            throw new InvalidOperationException(
                $"Experiment: credit to {evt.ToAccountId} fails on purpose (Experiments:FailCreditForAccountId).");
        }

        // Any exception below = rollback of everything (inbox row included) and a retry of the message.
        await using var tx = await db.Database.BeginTransactionAsync(ct);

        if (!await inbox.TryMarkProcessedAsync(evt.EventId, context.ConsumerGroup, ct))
        {
            await tx.RollbackAsync(ct);
            logger.LogInformation("Duplicate CreditRequested {EventId} for transfer {TransferId}: already processed, skipped",
                evt.EventId, transferId);
            return;
        }

        var invalid = MoneyMessageValidator.Validate(evt.FromAccountId, evt.ToAccountId, evt.Amount);
        if (invalid is not null)
        {
            // Should never happen: TransferRequestedHandler validated the same values before debiting. Retrying cannot
            // fix the message, so it goes straight to the DLQ. Throwing rolls back the inbox mark, so the message can be
            // replayed after the cause is fixed.
            throw new PoisonMessageException($"Invalid CreditRequested {evt.EventId} for transfer {transferId}: {invalid}");
        }

        // (Experiments:UnsafeReadModifyWrite switches to the broken read-modify-write of PLAN 10.3 variant C.)
        var credited = experiment.UnsafeReadModifyWrite
            ? await db.UnsafeTryCreditAsync(evt.ToAccountId, evt.Amount, experiment.UnsafeDelayMs, ct)
            : await db.TryCreditAsync(evt.ToAccountId, evt.Amount, ct);
        if (!credited)
        {
            // Destination missing or not ACTIVE. The source was already debited, so the money must go back.
            await CommitCreditFailedAsync(tx, evt, await GetCreditFailureReasonAsync(evt, ct), ct);
            return;
        }

        db.LedgerEntries.Add(new LedgerEntry
        {
            AccountId = evt.ToAccountId,
            TransferId = transferId,
            Amount = evt.Amount,
            Type = LedgerEntryType.Credit,
        });

        // Key = transferId (all events of one transfer on this topic stay ordered).
        outbox.Add(new AccountCredited
        {
            CorrelationId = transferId,
            AccountId = evt.ToAccountId,
            Amount = evt.Amount,
        }, transferId);

        try
        {
            await db.SaveChangesAsync(ct);
        }
        catch (DbUpdateException ex) when (ex.IsLedgerDuplicate())
        {
            // Already credited for this transfer (ADR 0002 layer 2): roll back everything, publish nothing
            // (the first run's AccountCredited is in the outbox already), commit the offset.
            await tx.RollbackAsync(ct);
            logger.LogWarning("Transfer {TransferId} already credited, skipping duplicate {EventId}", transferId, evt.EventId);
            return;
        }

        await tx.CommitAsync(ct);

        // Balance changed: evict the cached GET /api/accounts/{id} AFTER the commit (why after: see AccountCache).
        // Never throws, so a Redis problem cannot roll back or retry a debit/credit that is already committed.
        await cache.EvictAsync(evt.ToAccountId);

        logger.LogInformation("Credited {Amount} to {AccountId} for transfer {TransferId}", evt.Amount, evt.ToAccountId, transferId);
    }

    /// <summary>The credit UPDATE matched 0 rows: read the account (read-only) to tell the user why.</summary>
    private async Task<string> GetCreditFailureReasonAsync(CreditRequested evt, CancellationToken ct)
    {
        var account = await db.Accounts.AsNoTracking()
            .Where(a => a.Id == evt.ToAccountId)
            .Select(a => new { a.Status })
            .SingleOrDefaultAsync(ct);

        return account switch
        {
            null => DebitFailureReasons.AccountNotFound,
            { Status: not AccountStatus.Active } => DebitFailureReasons.AccountNotActive,
            // ACTIVE now but the UPDATE matched nothing: the status changed in between. Retry the message.
            _ => throw new InvalidOperationException(
                $"Credit to {evt.ToAccountId} matched no row although the account is ACTIVE; retrying."),
        };
    }

    /// <summary>
    /// Compensation: AccountCreditFailed (for Transfer Service) + RefundRequested (for <see cref="RefundRequestedHandler"/>),
    /// committed together with the inbox mark. Either both events will be sent or neither.
    /// </summary>
    private async Task CommitCreditFailedAsync(
        Microsoft.EntityFrameworkCore.Storage.IDbContextTransaction tx, CreditRequested evt, string reason, CancellationToken ct)
    {
        var transferId = evt.CorrelationId;

        // Key = transferId, like every result event Transfer Service consumes.
        outbox.Add(new AccountCreditFailed
        {
            CorrelationId = transferId,
            AccountId = evt.ToAccountId,
            FromAccountId = evt.FromAccountId,
            Amount = evt.Amount,
            Reason = reason,
        }, transferId);

        // Key = fromAccountId: refunds of one account stay in order on account.refund-requested.
        outbox.Add(new RefundRequested
        {
            CorrelationId = transferId,
            AccountId = evt.FromAccountId,
            Amount = evt.Amount,
            Reason = reason,
        }, evt.FromAccountId);

        await db.SaveChangesAsync(ct);
        await tx.CommitAsync(ct);

        logger.LogWarning("Credit of {Amount} to {AccountId} for transfer {TransferId} failed ({Reason}): refund of {FromAccountId} requested",
            evt.Amount, evt.ToAccountId, transferId, reason, evt.FromAccountId);
    }
}
