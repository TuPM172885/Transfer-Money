using Confluent.Kafka;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Options;
using TransferMoney.AccountService.Data;
using TransferMoney.Shared.Contracts;
using TransferMoney.Shared.Kafka;

namespace TransferMoney.AccountService.Consumers;

/// <summary>
/// Step 2 of the saga: credit the destination account.
/// Consumes <c>account.credit-requested</c> (key = toAccountId, published by <see cref="TransferRequestedConsumer"/>)
/// and publishes <c>account.credited</c>.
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
        var publisher = services.GetRequiredService<IEventPublisher>();
        var transferId = evt.CorrelationId;

        var invalid = MoneyMessageValidator.Validate(evt.FromAccountId, evt.ToAccountId, evt.Amount);
        if (invalid is not null)
        {
            // Should never happen: TransferRequestedConsumer validated the same values before debiting.
            // Retrying cannot fix the message, so skip it (return = offset committed) and leave a loud log.
            // TODO phase 4: send it to a DLQ instead of dropping it.
            Logger.LogError("Skipping invalid CreditRequested {EventId} for transfer {TransferId}: {Problem}",
                evt.EventId, transferId, invalid);
            return;
        }

        // TODO phase 3: check/insert processed_messages(event_id) in this same transaction.
        await using (var tx = await db.Database.BeginTransactionAsync(ct))
        {
            if (!await db.TryCreditAsync(evt.ToAccountId, evt.Amount, ct))
            {
                // Destination missing or not ACTIVE. The source was already debited, so the money must go back.
                // TODO phase 4: publish AccountCreditFailed (key transferId) + RefundRequested (key fromAccountId).
                // For now the transfer stays DEBITED and the money is "in flight"; returning commits the offset.
                await tx.RollbackAsync(ct);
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

            try
            {
                await db.SaveChangesAsync(ct);
            }
            catch (DbUpdateException ex) when (ex.IsUniqueViolation())
            {
                // Already credited for this transfer (ADR 0002 layer 2): roll back, publish nothing, commit offset.
                // Same phase 2 gap as in TransferRequestedConsumer, fixed by the outbox in phase 3.
                await tx.RollbackAsync(ct);
                Logger.LogWarning("Transfer {TransferId} already credited, skipping duplicate {EventId}", transferId, evt.EventId);
                return;
            }

            await tx.CommitAsync(ct);
        }

        Logger.LogInformation("Credited {Amount} to {AccountId} for transfer {TransferId}", evt.Amount, evt.ToAccountId, transferId);

        // Publish after commit (dual write, phase 3 replaces with the outbox). Key = transferId.
        // CancellationToken.None, not ct: the credit is committed, so a Ctrl+C must not cancel this publish
        // (the transfer would stay DEBITED). Shutdown waits for it; MessageTimeoutMs (15 s) bounds the wait.
        await publisher.PublishAsync(new AccountCredited
        {
            CorrelationId = transferId,
            AccountId = evt.ToAccountId,
            Amount = evt.Amount,
        }, transferId, CancellationToken.None);
    }
}
