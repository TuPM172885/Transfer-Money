using Confluent.Kafka;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Options;
using TransferMoney.AccountService.Data;
using TransferMoney.Shared.Contracts;
using TransferMoney.Shared.Kafka;

namespace TransferMoney.AccountService.Consumers;

/// <summary>
/// Step 1 of the saga: debit the source account.
/// Consumes <c>transfer.requested</c> (key = fromAccountId) and publishes either
/// <c>account.debited</c> + <c>account.credit-requested</c>, or <c>account.debit-failed</c>.
/// </summary>
/// <remarks>
/// Group "account-service.transfer-requested": every AccountService instance joins the same group, so the 3 partitions of
/// <c>transfer.requested</c> are split between them. Because the key is fromAccountId, all debits of one
/// account land in one partition and are processed in the order they were requested.
/// </remarks>
public sealed class TransferRequestedConsumer(
    IServiceScopeFactory scopeFactory,
    IOptions<KafkaOptions> options,
    ILogger<TransferRequestedConsumer> logger)
    : KafkaConsumerWorker<TransferRequested>(Topics.TransferRequested, ConsumerGroups.For(Topics.TransferRequested), scopeFactory, options.Value, logger)
{
    protected override async Task HandleAsync(
        TransferRequested evt,
        ConsumeResult<string, byte[]> raw,
        IServiceProvider services,
        CancellationToken ct)
    {
        var db = services.GetRequiredService<AccountDbContext>();
        var publisher = services.GetRequiredService<IEventPublisher>();
        var transferId = evt.CorrelationId;

        var invalid = MoneyMessageValidator.Validate(evt.FromAccountId, evt.ToAccountId, evt.Amount);
        if (invalid is not null)
        {
            // Never touch a balance for an invalid message. Tell Transfer Service so the transfer ends FAILED
            // (if it exists) instead of staying PENDING, then return so the offset is committed.
            Logger.LogWarning("Rejecting TransferRequested {EventId} for transfer {TransferId}: {Problem}",
                evt.EventId, transferId, invalid);
            await PublishDebitFailedAsync(publisher, evt, DebitFailureReasons.InvalidRequest, ct);
            return;
        }

        // TODO phase 3: check/insert processed_messages(event_id) in this same transaction.
        await using (var tx = await db.Database.BeginTransactionAsync(ct))
        {
            if (!await db.TryDebitAsync(evt.FromAccountId, evt.Amount, ct))
            {
                await tx.RollbackAsync(ct);
                await PublishDebitFailedAsync(publisher, evt, await GetDebitFailureReasonAsync(db, evt, ct), ct);
                return;
            }

            db.LedgerEntries.Add(new LedgerEntry
            {
                AccountId = evt.FromAccountId,
                TransferId = transferId,
                Amount = evt.Amount,
                Type = LedgerEntryType.Debit,
            });

            try
            {
                await db.SaveChangesAsync(ct);
            }
            catch (DbUpdateException ex) when (ex.IsUniqueViolation())
            {
                // ADR 0002 layer 2: this transfer already has a DEBIT row, so this message is a duplicate
                // (redelivery after a crash before the offset commit, replay, ...). Roll back (undoes the
                // UPDATE above, so no double debit), publish nothing, and return so the offset is committed.
                // Phase 2 gap: if the first run crashed after the DB commit but before publishing, those
                // events are lost and the saga is stuck. Phase 3's outbox makes this exact: the events are
                // written in the same transaction as the ledger row, so "duplicate" really means "already sent".
                await tx.RollbackAsync(ct);
                Logger.LogWarning("Transfer {TransferId} already debited, skipping duplicate {EventId}", transferId, evt.EventId);
                return;
            }

            await tx.CommitAsync(ct);
        }

        Logger.LogInformation("Debited {Amount} from {AccountId} for transfer {TransferId}", evt.Amount, evt.FromAccountId, transferId);

        // Publish AFTER the DB commit. This is the "dual write" problem: DB commit and Kafka publish are two
        // separate writes. If we crash between them, the money is gone from the source account but no event
        // is ever sent. Phase 3 fixes it with the transactional outbox.
        // If a publish throws, the worker retries the message, hits the duplicate branch above, and the
        // missing event is not sent either: the same gap, closed by the outbox.

        // CancellationToken.None from here on, not ct: the debit is committed, so a Ctrl+C must not cancel these
        // publishes halfway (no CreditRequested = money taken but never credited, saga stuck). Shutdown waits
        // for them instead; the producer's MessageTimeoutMs (15 s) bounds that wait.

        // Result event for Transfer Service. Key = transferId: all events of one transfer on this topic stay ordered.
        await publisher.PublishAsync(new AccountDebited
        {
            CorrelationId = transferId,
            AccountId = evt.FromAccountId,
            Amount = evt.Amount,
        }, transferId, CancellationToken.None);

        // Next saga step, consumed by CreditRequestedConsumer. Key = toAccountId (not transferId): all credits
        // of the destination account go to the same partition of account.credit-requested and are applied
        // in order by one consumer. Correctness of the balance still comes from the conditional UPDATE,
        // because debits/refunds of the same account run on other topics in parallel (ADR 0002).
        await publisher.PublishAsync(new CreditRequested
        {
            CorrelationId = transferId,
            FromAccountId = evt.FromAccountId,
            ToAccountId = evt.ToAccountId,
            Amount = evt.Amount,
        }, evt.ToAccountId, CancellationToken.None);
    }

    /// <summary>The UPDATE matched 0 rows: read the account (read-only) to tell the user why.</summary>
    private static async Task<string> GetDebitFailureReasonAsync(AccountDbContext db, TransferRequested evt, CancellationToken ct)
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

    private async Task PublishDebitFailedAsync(IEventPublisher publisher, TransferRequested evt, string reason, CancellationToken ct)
    {
        Logger.LogInformation("Debit of {Amount} from {AccountId} for transfer {TransferId} failed: {Reason}",
            evt.Amount, evt.FromAccountId, evt.CorrelationId, reason);

        // Nothing changed in the DB, so publishing again on a redelivery is harmless (Transfer Service
        // treats a second debit-failed for a FAILED transfer as a no-op, ADR 0001 section 6).
        // ct is fine here: if shutdown cancels this, the offset is not committed and the message is re-read.
        await publisher.PublishAsync(new AccountDebitFailed
        {
            CorrelationId = evt.CorrelationId,
            AccountId = evt.FromAccountId,
            Amount = evt.Amount,
            Reason = reason,
        }, evt.CorrelationId, ct);
    }
}
