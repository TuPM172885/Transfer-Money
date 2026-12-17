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
/// Step 1 of the saga: debit the source account.
/// Consumes <c>transfer.requested</c> (key = fromAccountId) and publishes (via the outbox) either
/// <c>account.debited</c> + <c>account.credit-requested</c>, or <c>account.debit-failed</c>.
/// </summary>
/// <remarks>
/// <para>Group "account-service.transfer-requested" (registered in Program.cs with <c>AddKafkaConsumer</c>, which also
/// starts the retry consumer of <c>transfer.requested.retry</c> running this same handler): every AccountService
/// instance joins the same group, so the 3
/// partitions of <c>transfer.requested</c> are split between them. Because the key is fromAccountId, all debits of
/// one account land in one partition and are processed in the order they were requested.</para>
/// <para>Everything happens in ONE DB transaction: inbox mark, balance UPDATE, ledger row, outbox rows. Either all of
/// it is committed (then the offset is committed) or none of it (then the message is retried, see ADR 0004). There is no window
/// where the money moved but the events are missing: the outbox publisher sends them after the commit.</para>
/// </remarks>
public sealed class TransferRequestedHandler(
    AccountDbContext db,
    IInbox inbox,
    IOutbox outbox,
    AccountCache cache,
    IOptions<ExperimentOptions> experiments,
    ILogger<TransferRequestedHandler> logger) : IKafkaHandler<TransferRequested>
{
    public async Task HandleAsync(TransferRequested evt, KafkaMessageContext context, CancellationToken ct)
    {
        var transferId = evt.CorrelationId;
        var experiment = experiments.Value;

        // EXPERIMENT ONLY (Experiments:ConsumerDelayMs, 0 by default): slow consumer, to build visible lag.
        await experiment.DelayConsumerAsync(ct);

        // EXPERIMENT ONLY (Experiments:ThrowInDebitForAccountId, unset by default): simulate a bug for one source
        // account. InvalidOperationException counts as transient, so the message goes through in-place retries, the
        // retry topic and finally the DLQ. Thrown before the transaction: nothing is written, a later replay succeeds.
        if (experiment.ThrowInDebitForAccountId is { } throwFor && throwFor == evt.FromAccountId)
        {
            throw new InvalidOperationException(
                $"Experiment: debit from {evt.FromAccountId} fails on purpose (Experiments:ThrowInDebitForAccountId).");
        }

        // Any exception below disposes the transaction without commit = rollback of everything, including the
        // inbox row; the worker then retries the message.
        await using var tx = await db.Database.BeginTransactionAsync(ct);

        // 1. Idempotency: already processed by this group (redelivery, replay, outbox resend) -> do nothing.
        if (!await inbox.TryMarkProcessedAsync(evt.EventId, context.ConsumerGroup, ct))
        {
            await tx.RollbackAsync(ct);
            logger.LogInformation("Duplicate TransferRequested {EventId} for transfer {TransferId}: already processed, skipped",
                evt.EventId, transferId);
            return; // offset is committed
        }

        // 2. Never touch a balance for an invalid message. Tell Transfer Service so the transfer ends FAILED.
        var invalid = MoneyMessageValidator.Validate(evt.FromAccountId, evt.ToAccountId, evt.Amount);
        if (invalid is not null)
        {
            logger.LogWarning("Rejecting TransferRequested {EventId} for transfer {TransferId}: {Problem}",
                evt.EventId, transferId, invalid);
            await CommitDebitFailedAsync(tx, evt, DebitFailureReasons.InvalidRequest, ct);
            return;
        }

        // 3. Conditional UPDATE (ADR 0002): 0 rows = missing, not active, or not enough money.
        // (Experiments:UnsafeReadModifyWrite switches to the broken read-modify-write of PLAN 10.3 variant C.)
        var debited = experiment.UnsafeReadModifyWrite
            ? await db.UnsafeTryDebitAsync(evt.FromAccountId, evt.Amount, experiment.UnsafeDelayMs, ct)
            : await db.TryDebitAsync(evt.FromAccountId, evt.Amount, ct);
        if (!debited)
        {
            await CommitDebitFailedAsync(tx, evt, await GetDebitFailureReasonAsync(evt, ct), ct);
            return;
        }

        // 4. Ledger row + 5. outbox rows.
        db.LedgerEntries.Add(new LedgerEntry
        {
            AccountId = evt.FromAccountId,
            TransferId = transferId,
            Amount = evt.Amount,
            Type = LedgerEntryType.Debit,
        });

        // Result event for Transfer Service. Key = transferId: all events of one transfer on this topic stay ordered.
        outbox.Add(new AccountDebited
        {
            CorrelationId = transferId,
            AccountId = evt.FromAccountId,
            Amount = evt.Amount,
        }, transferId);

        // Next saga step, consumed by CreditRequestedHandler. Key = toAccountId (not transferId): all credits
        // of the destination account go to the same partition of account.credit-requested and are applied
        // in order by one consumer. Correctness of the balance still comes from the conditional UPDATE,
        // because debits/refunds of the same account run on other topics in parallel (ADR 0002).
        outbox.Add(new CreditRequested
        {
            CorrelationId = transferId,
            FromAccountId = evt.FromAccountId,
            ToAccountId = evt.ToAccountId,
            Amount = evt.Amount,
        }, evt.ToAccountId);

        try
        {
            await db.SaveChangesAsync(ct);
        }
        catch (DbUpdateException ex) when (ex.IsLedgerDuplicate())
        {
            // ADR 0002 layer 2: this transfer already has a DEBIT row, i.e. the same debit arrived again with a
            // different eventId (so the inbox did not catch it). Roll back everything (the UPDATE above too, so no
            // double debit) and publish nothing: the first run wrote its events to the outbox in the same
            // transaction as its ledger row, so they are already sent or about to be. Return = offset committed.
            await tx.RollbackAsync(ct);
            logger.LogWarning("Transfer {TransferId} already debited, skipping duplicate {EventId}", transferId, evt.EventId);
            return;
        }

        // 6. Commit: balance, ledger, inbox mark and outbox rows become visible together.
        await tx.CommitAsync(ct);

        // Balance changed: evict the cached GET /api/accounts/{id} AFTER the commit (why after: see AccountCache).
        // Never throws, so a Redis problem cannot roll back or retry a debit/credit that is already committed.
        await cache.EvictAsync(evt.FromAccountId);

        logger.LogInformation("Debited {Amount} from {AccountId} for transfer {TransferId}", evt.Amount, evt.FromAccountId, transferId);
    }

    /// <summary>The UPDATE matched 0 rows: read the account (read-only) to tell the user why.</summary>
    private async Task<string> GetDebitFailureReasonAsync(TransferRequested evt, CancellationToken ct)
    {
        var account = await db.Accounts.AsNoTracking()
            .Where(a => a.Id == evt.FromAccountId)
            .Select(a => new { a.Status, a.Balance })
            .SingleOrDefaultAsync(ct);

        return account switch
        {
            null => DebitFailureReasons.AccountNotFound,
            { Status: not AccountStatus.Active } => DebitFailureReasons.AccountNotActive,
            _ => DebitFailureReasons.InsufficientFunds,
        };
    }

    /// <summary>Writes AccountDebitFailed to the outbox and commits it together with the inbox mark.</summary>
    private async Task CommitDebitFailedAsync(
        Microsoft.EntityFrameworkCore.Storage.IDbContextTransaction tx, TransferRequested evt, string reason, CancellationToken ct)
    {
        outbox.Add(new AccountDebitFailed
        {
            CorrelationId = evt.CorrelationId,
            AccountId = evt.FromAccountId,
            Amount = evt.Amount,
            Reason = reason,
        }, evt.CorrelationId);

        await db.SaveChangesAsync(ct);
        await tx.CommitAsync(ct);

        logger.LogInformation("Debit of {Amount} from {AccountId} for transfer {TransferId} failed: {Reason}",
            evt.Amount, evt.FromAccountId, evt.CorrelationId, reason);
    }
}
