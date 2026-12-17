using Microsoft.EntityFrameworkCore;
using TransferMoney.Shared.Contracts;
using TransferMoney.Shared.Kafka;
using TransferMoney.TransferService.Data;
using TransferMoney.TransferService.Domain;

namespace TransferMoney.TransferService.Saga;

/// <summary>
/// Applies one Account Service result event to its transfer: evaluate the state machine, write the new status
/// with a conditional UPDATE, then publish TransferCompleted / TransferFailed. Scoped (one per Kafka message).
/// </summary>
public sealed class TransferEventHandler(
    TransferDbContext db,
    IEventPublisher publisher,
    ILogger<TransferEventHandler> logger)
{
    // First try + one re-evaluation after a concurrent change. More is not needed: every transition moves
    // the transfer closer to a terminal state, and terminal states turn every event into a no-op.
    private const int MaxAttempts = 2;

    public async Task HandleAsync(IntegrationEvent evt, CancellationToken ct)
    {
        var transferId = evt.CorrelationId; // correlationId = transferId for every saga event

        for (var attempt = 1; attempt <= MaxAttempts; attempt++)
        {
            var transfer = await db.Transfers.AsNoTracking().SingleOrDefaultAsync(t => t.Id == transferId, ct);
            if (transfer is null)
            {
                // Not ours (or a test message). Retrying would block the partition forever, so skip it:
                // returning normally lets the worker commit the offset.
                logger.LogWarning("{EventType} for unknown transfer {TransferId}: ignored", evt.EventType, transferId);
                return;
            }

            var decision = TransferStateMachine.Evaluate(transfer.Status, evt);
            if (decision.IsNoOp)
            {
                LogNoOp(evt, transfer, decision);
                // No-op still returns normally -> offset is committed. A late event is not an error; if we threw,
                // the consumer would retry the same message forever and stall the whole partition.
                return;
            }

            var updated = await TryApplyAsync(transferId, evt, decision, ct);
            if (updated)
            {
                logger.LogInformation("Transfer {TransferId}: {From} -> {To} on {EventType}",
                    transferId, transfer.Status.ToName(), decision.NewStatus!.Value.ToName(), evt.EventType);

                await PublishOutgoingAsync(transfer, decision);
                return;
            }

            // 0 rows: another consumer (one of the other 4 topics) changed the status between our SELECT and
            // UPDATE, to a status from which this event means something else. Read again and decide again.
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

    private async Task PublishOutgoingAsync(Transfer transfer, TransitionDecision decision)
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

        if (outgoing is null)
        {
            return;
        }

        // Phase 2 dual write: the status UPDATE is already committed. If the process dies (or the publish throws)
        // here, the transfer is COMPLETED/FAILED in the DB but transfer.completed/failed is never sent, and the
        // redelivered message is a no-op because the status is already terminal. Phase 3 fixes this by writing
        // the event to the outbox in the same transaction as the UPDATE.
        // Key = transferId: all final events of one transfer go to the same partition (ADR 0001 section 3).
        // CancellationToken.None, not ct: the UPDATE is committed, so a Ctrl+C now must not abort the publish
        // (it would be lost for good, see above). Shutdown waits for it; MessageTimeoutMs (15 s) bounds the wait.
        await publisher.PublishAsync(outgoing, transfer.Id, CancellationToken.None);
        logger.LogInformation("Published {EventType} for transfer {TransferId}", outgoing.EventType, transfer.Id);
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
