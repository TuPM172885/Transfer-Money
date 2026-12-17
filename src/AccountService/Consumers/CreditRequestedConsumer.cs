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
/// Step 2 of the saga: credit the destination account.
/// Consumes <c>account.credit-requested</c> (key = toAccountId, published by <see cref="TransferRequestedConsumer"/>)
/// and publishes (via the outbox) <c>account.credited</c>.
/// Inbox mark, balance UPDATE, ledger row and outbox row are written in one DB transaction.
/// </summary>
public sealed class CreditRequestedConsumer(
    IServiceScopeFactory scopeFactory,
    IOptions<KafkaOptions> options,
    ILogger<CreditRequestedConsumer> logger)
    : KafkaConsumerWorker<CreditRequested>(Topics.CreditRequested, ConsumerGroups.For(Topics.CreditRequested), scopeFactory, options.Value, logger)
{
    protected override async Task HandleAsync(
        CreditRequested evt,
        ConsumeResult<string, byte[]> raw,
        IServiceProvider services,
        CancellationToken ct)
    {
        var db = services.GetRequiredService<AccountDbContext>();
        var inbox = services.GetRequiredService<IInbox>();
        var outbox = services.GetRequiredService<IOutbox>();
        var transferId = evt.CorrelationId;

        // Any exception below = rollback of everything (inbox row included) and a retry of the message.
        await using var tx = await db.Database.BeginTransactionAsync(ct);

        if (!await inbox.TryMarkProcessedAsync(evt.EventId, GroupId, ct))
        {
            await tx.RollbackAsync(ct);
            Logger.LogInformation("Duplicate CreditRequested {EventId} for transfer {TransferId}: already processed, skipped",
                evt.EventId, transferId);
            return;
        }

        var invalid = MoneyMessageValidator.Validate(evt.FromAccountId, evt.ToAccountId, evt.Amount);
        if (invalid is not null)
        {
            // Should never happen: TransferRequestedConsumer validated the same values before debiting.
            // Retrying cannot fix the message, so record it as processed, skip it and leave a loud log.
            // TODO phase 4: send it to a DLQ instead of dropping it.
            await tx.CommitAsync(ct);
            Logger.LogError("Skipping invalid CreditRequested {EventId} for transfer {TransferId}: {Problem}",
                evt.EventId, transferId, invalid);
            return;
        }

        if (!await db.TryCreditAsync(evt.ToAccountId, evt.Amount, ct))
        {
            // Destination missing or not ACTIVE. The source was already debited, so the money must go back.
            // TODO phase 4: outbox AccountCreditFailed (key transferId) + RefundRequested (key fromAccountId) here.
            // For now the transfer stays DEBITED and the money is "in flight"; the message is recorded as processed.
            await tx.CommitAsync(ct);
            Logger.LogError(
                "Credit of {Amount} to {AccountId} for transfer {TransferId} failed (account missing or not active); refund not implemented yet (phase 4)",
                evt.Amount, evt.ToAccountId, transferId);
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
            Logger.LogWarning("Transfer {TransferId} already credited, skipping duplicate {EventId}", transferId, evt.EventId);
            return;
        }

        await tx.CommitAsync(ct);

        Logger.LogInformation("Credited {Amount} to {AccountId} for transfer {TransferId}", evt.Amount, evt.ToAccountId, transferId);
    }
}
