using Confluent.Kafka;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Options;
using TransferMoney.AccountService.Data;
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
/// <para>Group "account-service.transfer-requested": every AccountService instance joins the same group, so the 3
/// partitions of <c>transfer.requested</c> are split between them. Because the key is fromAccountId, all debits of
/// one account land in one partition and are processed in the order they were requested.</para>
/// <para>Everything happens in ONE DB transaction: inbox mark, balance UPDATE, ledger row, outbox rows. Either all of
/// it is committed (then the offset is committed) or none of it (then the message is retried). There is no window
/// where the money moved but the events are missing: the outbox publisher sends them after the commit.</para>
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
        var inbox = services.GetRequiredService<IInbox>();
        var outbox = services.GetRequiredService<IOutbox>();
        var transferId = evt.CorrelationId;

        // Any exception below disposes the transaction without commit = rollback of everything, including the
        // inbox row; the worker then retries the message.
        await using var tx = await db.Database.BeginTransactionAsync(ct);

        // 1. Idempotency: already processed by this group (redelivery, replay, outbox resend) -> do nothing.
        if (!await inbox.TryMarkProcessedAsync(evt.EventId, GroupId, ct))
        {
            await tx.RollbackAsync(ct);
            Logger.LogInformation("Duplicate TransferRequested {EventId} for transfer {TransferId}: already processed, skipped",
                evt.EventId, transferId);
            return; // offset is committed
        }

        // 2. Never touch a balance for an invalid message. Tell Transfer Service so the transfer ends FAILED.
        var invalid = MoneyMessageValidator.Validate(evt.FromAccountId, evt.ToAccountId, evt.Amount);
        if (invalid is not null)
        {
            Logger.LogWarning("Rejecting TransferRequested {EventId} for transfer {TransferId}: {Problem}",
                evt.EventId, transferId, invalid);
            await CommitDebitFailedAsync(db, outbox, tx, evt, DebitFailureReasons.InvalidRequest, ct);
            return;
        }

        // 3. Conditional UPDATE (ADR 0002): 0 rows = missing, not active, or not enough money.
        if (!await db.TryDebitAsync(evt.FromAccountId, evt.Amount, ct))
        {
            await CommitDebitFailedAsync(db, outbox, tx, evt, await GetDebitFailureReasonAsync(db, evt, ct), ct);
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

        // Next saga step, consumed by CreditRequestedConsumer. Key = toAccountId (not transferId): all credits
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
            Logger.LogWarning("Transfer {TransferId} already debited, skipping duplicate {EventId}", transferId, evt.EventId);
            return;
        }

        // 6. Commit: balance, ledger, inbox mark and outbox rows become visible together.
        await tx.CommitAsync(ct);

        Logger.LogInformation("Debited {Amount} from {AccountId} for transfer {TransferId}", evt.Amount, evt.FromAccountId, transferId);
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

    /// <summary>Writes AccountDebitFailed to the outbox and commits it together with the inbox mark.</summary>
    private async Task CommitDebitFailedAsync(
        AccountDbContext db, IOutbox outbox, Microsoft.EntityFrameworkCore.Storage.IDbContextTransaction tx,
        TransferRequested evt, string reason, CancellationToken ct)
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

        Logger.LogInformation("Debit of {Amount} from {AccountId} for transfer {TransferId} failed: {Reason}",
            evt.Amount, evt.FromAccountId, evt.CorrelationId, reason);
    }
}
