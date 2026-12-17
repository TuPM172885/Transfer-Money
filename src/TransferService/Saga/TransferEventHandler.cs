using Microsoft.EntityFrameworkCore;
using TransferMoney.Shared.Contracts;
using TransferMoney.Shared.Inbox;
using TransferMoney.Shared.Outbox;
using TransferMoney.TransferService.Data;
using TransferMoney.TransferService.Domain;

namespace TransferMoney.TransferService.Saga;

/// <summary>
/// Applies one Account Service result event to its transfer: evaluate the state machine, write the new status
/// with a conditional UPDATE and put TransferCompleted / TransferFailed into the outbox, all in one DB transaction
/// together with the inbox mark. Scoped (one per Kafka message).
/// </summary>
public sealed class TransferEventHandler(
    TransferDbContext db,
    IInbox inbox,
    IOutbox outbox,
    ILogger<TransferEventHandler> logger)
{
    // First try + one re-evaluation after a concurrent change. More is not needed: every transition moves
    // the transfer closer to a terminal state, and terminal states turn every event into a no-op.
    private const int MaxAttempts = 2;

    /// <param name="evt">The incoming event.</param>
    /// <param name="consumerGroup">Group id of the consumer (deduplication in processed_messages is per group).</param>
    /// <param name="ct">Host shutdown.</param>
    public async Task HandleAsync(IntegrationEvent evt, string consumerGroup, CancellationToken ct)
    {
        var transferId = evt.CorrelationId; // correlationId = transferId for every saga event

        for (var attempt = 1; attempt <= MaxAttempts; attempt++)
        {
            // A new transaction per attempt: an attempt that lost the race is rolled back completely
            // (its inbox row too) and the next one starts clean. Any exception = rollback + retry of the message.
            await using var tx = await db.Database.BeginTransactionAsync(ct);

            if (!await inbox.TryMarkProcessedAsync(evt.EventId, consumerGroup, ct))
            {
                await tx.RollbackAsync(ct);
                logger.LogInformation("Duplicate {EventType} {EventId} for transfer {TransferId}: already processed, skipped",
                    evt.EventType, evt.EventId, transferId);
                return; // offset is committed
            }

            var transfer = await db.Transfers.AsNoTracking().SingleOrDefaultAsync(t => t.Id == transferId, ct);
            if (transfer is null)
            {
                // Not ours (or a test message). Retrying would block the partition forever, so record it as
                // processed and skip it: returning normally lets the worker commit the offset.
                await tx.CommitAsync(ct);
                logger.LogWarning("{EventType} for unknown transfer {TransferId}: ignored", evt.EventType, transferId);
                return;
            }

            var decision = TransferStateMachine.Evaluate(transfer.Status, evt);
            if (decision.IsNoOp)
            {
                // A late or duplicate event is not an error (ADR 0001 section 6): record it as processed and commit.
                // If we threw, the consumer would retry the same message forever and stall the whole partition.
                await tx.CommitAsync(ct);
                LogNoOp(evt, transfer, decision);
                return;
            }

            if (await TryApplyAsync(transferId, evt, decision, ct))
            {
                AddOutgoingToOutbox(transfer, decision);
                await db.SaveChangesAsync(ct);

                // Status, inbox mark and outgoing event commit together: if the status changed, the
                // TransferCompleted/TransferFailed event is guaranteed to be sent by the outbox publisher.
                await tx.CommitAsync(ct);

                logger.LogInformation("Transfer {TransferId}: {From} -> {To} on {EventType}",
                    transferId, transfer.Status.ToName(), decision.NewStatus!.Value.ToName(), evt.EventType);
                return;
            }

            // 0 rows: another consumer (one of the other 4 topics) changed the status between our SELECT and
            // UPDATE, to a status from which this event means something else. Undo this attempt, read again, decide again.
            await tx.RollbackAsync(ct);
            logger.LogInformation("Transfer {TransferId} changed concurrently while applying {EventType}, re-evaluating",
                transferId, evt.EventType);
        }

        // Throwing = no commit; the worker retries the message after a backoff.
        throw new InvalidOperationException(
            $"Could not apply {evt.EventType} to transfer {transferId} after {MaxAttempts} attempts.");
    }

    /// <summary>
    /// <c>UPDATE transfers SET status = @new, ... WHERE id = @id AND status IN (@allowed...)</c>.
    /// One atomic statement (no read-modify-write in C#): Postgres re-checks the WHERE on the latest row
    /// version, so two consumers can never both move the same transfer out of the same status (ADR 0002).
    /// </summary>
    private async Task<bool> TryApplyAsync(Guid transferId, IntegrationEvent evt, TransitionDecision decision, CancellationToken ct)
    {
        var newStatus = decision.NewStatus!.Value;
        var allowedFrom = TransferStateMachine.AllowedFrom(evt, decision);
        var reason = decision.FailureReason;
        var now = DateTimeOffset.UtcNow;

        var rows = await db.Transfers
            .Where(t => t.Id == transferId && allowedFrom.Contains(t.Status))
            .ExecuteUpdateAsync(s =>
            {
                s.SetProperty(t => t.Status, newStatus);
                s.SetProperty(t => t.UpdatedAt, now);
                if (reason is not null)
                {
                    s.SetProperty(t => t.FailureReason, reason);
                }
            }, ct);

        return rows == 1;
    }

    private void AddOutgoingToOutbox(Transfer transfer, TransitionDecision decision)
    {
        IntegrationEvent? outgoing = decision.Outgoing switch
        {
            OutgoingEvent.TransferCompleted => new TransferCompleted
            {
                CorrelationId = transfer.Id,
                FromAccountId = transfer.FromAccountId,
                ToAccountId = transfer.ToAccountId,
                Amount = transfer.Amount,
            },
            OutgoingEvent.TransferFailed => new TransferFailed
            {
                CorrelationId = transfer.Id,
                FromAccountId = transfer.FromAccountId,
                ToAccountId = transfer.ToAccountId,
                Amount = transfer.Amount,
                Reason = decision.FailureReason ?? "unknown",
            },
            _ => null,
        };

        if (outgoing is not null)
        {
            // Key = transferId: all final events of one transfer go to the same partition (ADR 0001 section 3).
            outbox.Add(outgoing, transfer.Id);
        }
    }

    private void LogNoOp(IntegrationEvent evt, Transfer transfer, TransitionDecision decision)
    {
        if (decision.Kind == TransitionKind.Impossible)
        {
            logger.LogError("{EventType} cannot happen for transfer {TransferId} in status {Status}: ignored, investigate",
                evt.EventType, transfer.Id, transfer.Status.ToName());
        }
        else
        {
            logger.LogInformation("{EventType} for transfer {TransferId} in status {Status}: no-op ({Kind})",
                evt.EventType, transfer.Id, transfer.Status.ToName(), decision.Kind);
        }
    }
}
