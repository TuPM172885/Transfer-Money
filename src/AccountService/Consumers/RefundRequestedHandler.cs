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
/// Compensation step of the saga: give the money back to the source account (ADR 0004 section 1).
/// Consumes <c>account.refund-requested</c> (key = fromAccountId, published by <see cref="CreditRequestedHandler"/>
/// when the credit failed) and publishes (via the outbox) <c>account.refunded</c>.
/// Group <c>account-service.account-refund-requested</c>. Inbox mark, balance UPDATE, ledger REFUND row and outbox row
/// are written in one DB transaction.
/// </summary>
public sealed class RefundRequestedHandler(
    AccountDbContext db,
    IInbox inbox,
    IOutbox outbox,
    AccountCache cache,
    IOptions<ExperimentOptions> experiments,
    ILogger<RefundRequestedHandler> logger) : IKafkaHandler<RefundRequested>
{
    public async Task HandleAsync(RefundRequested evt, KafkaMessageContext context, CancellationToken ct)
    {
        var transferId = evt.CorrelationId;
        var experiment = experiments.Value;

        // EXPERIMENT ONLY (Experiments:ConsumerDelayMs, 0 by default): slow consumer, to build visible lag.
        await experiment.DelayConsumerAsync(ct);

        await using var tx = await db.Database.BeginTransactionAsync(ct);

        // 1. Idempotency.
        if (!await inbox.TryMarkProcessedAsync(evt.EventId, context.ConsumerGroup, ct))
        {
            await tx.RollbackAsync(ct);
            logger.LogInformation("Duplicate RefundRequested {EventId} for transfer {TransferId}: already processed, skipped",
                evt.EventId, transferId);
            return;
        }

        if (MoneyMessageValidator.ValidateAmount(evt.Amount) is { } invalid)
        {
            // Never happens for a refund we created ourselves (the amount was debited before). No retry can fix it.
            throw new PoisonMessageException($"Invalid RefundRequested {evt.EventId} for transfer {transferId}: {invalid}");
        }

        // 2. Credit back WITHOUT a status check (ADR 0002 section 2): the money must return even if the account was
        // locked in the meantime. 0 rows = the account no longer exists, which cannot happen in the MVP (accounts are
        // never deleted): throw, so the message goes through retry and lands in the DLQ for a human to look at.
        // (Experiments:UnsafeReadModifyWrite switches to the broken read-modify-write of PLAN 10.3 variant C.)
        var refunded = experiment.UnsafeReadModifyWrite
            ? await db.UnsafeRefundAsync(evt.AccountId, evt.Amount, experiment.UnsafeDelayMs, ct)
            : await db.RefundAsync(evt.AccountId, evt.Amount, ct);
        if (!refunded)
        {
            throw new InvalidOperationException(
                $"Refund of {evt.Amount} to {evt.AccountId} for transfer {transferId} failed: account does not exist.");
        }

        // 3. Ledger REFUND. Unique (transfer_id, type) makes a second refund of the same transfer impossible.
        db.LedgerEntries.Add(new LedgerEntry
        {
            AccountId = evt.AccountId,
            TransferId = transferId,
            Amount = evt.Amount,
            Type = LedgerEntryType.Refund,
        });

        // 4. Result for Transfer Service (key = transferId). Reason copied, so the transfer can end FAILED with it
        // even if this event overtakes AccountCreditFailed.
        outbox.Add(new AccountRefunded
        {
            CorrelationId = transferId,
            AccountId = evt.AccountId,
            Amount = evt.Amount,
            Reason = evt.Reason,
        }, transferId);

        try
        {
            await db.SaveChangesAsync(ct);
        }
        catch (DbUpdateException ex) when (ex.IsLedgerDuplicate())
        {
            // Already refunded (same refund with another eventId): undo the UPDATE above, publish nothing, commit offset.
            await tx.RollbackAsync(ct);
            logger.LogWarning("Transfer {TransferId} already refunded, skipping duplicate {EventId}", transferId, evt.EventId);
            return;
        }

        // 5. Commit.
        await tx.CommitAsync(ct);

        // Balance changed: evict the cached GET /api/accounts/{id} AFTER the commit (why after: see AccountCache).
        // Never throws, so a Redis problem cannot roll back or retry a debit/credit that is already committed.
        await cache.EvictAsync(evt.AccountId);

        logger.LogInformation("Refunded {Amount} to {AccountId} for transfer {TransferId} ({Reason})",
            evt.Amount, evt.AccountId, transferId, evt.Reason);
    }
}
