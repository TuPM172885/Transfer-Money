using TransferMoney.Shared.Contracts;
using TransferMoney.TransferService.Domain;

namespace TransferMoney.TransferService.Saga;

/// <summary>Why an event did or did not change the transfer.</summary>
public enum TransitionKind
{
    /// <summary>The status changes to <see cref="TransitionDecision.NewStatus"/>.</summary>
    Transition,

    /// <summary>Same event (or an equivalent one) was already applied. Normal with at-least-once delivery.</summary>
    Duplicate,

    /// <summary>The event arrived after a later step already moved the transfer on. Normal: 5 topics, no global order.</summary>
    Late,

    /// <summary>A combination Account Service should never produce (e.g. debited and debit-failed). Logged as Error.</summary>
    Impossible,
}

/// <summary>Which final event, if any, Transfer Service writes to the outbox together with the status change.</summary>
public enum OutgoingEvent
{
    None,
    TransferCompleted,
    TransferFailed,
}

/// <summary>Result of <see cref="TransferStateMachine.Evaluate"/>.</summary>
/// <param name="Kind">Transition or one of the no-op reasons.</param>
/// <param name="NewStatus">Only set when <paramref name="Kind"/> is <see cref="TransitionKind.Transition"/>.</param>
/// <param name="FailureReason">Written to <c>failure_reason</c> together with the new status (null = keep).</param>
/// <param name="Outgoing">Final event to write to the outbox in the same transaction.</param>
public sealed record TransitionDecision(
    TransitionKind Kind,
    TransferStatus? NewStatus = null,
    string? FailureReason = null,
    OutgoingEvent Outgoing = OutgoingEvent.None)
{
    public bool IsNoOp => Kind != TransitionKind.Transition;

    public static TransitionDecision Duplicate { get; } = new(TransitionKind.Duplicate);
    public static TransitionDecision Late { get; } = new(TransitionKind.Late);
    public static TransitionDecision Impossible { get; } = new(TransitionKind.Impossible);

    public static TransitionDecision To(TransferStatus status, string? reason = null, OutgoingEvent outgoing = OutgoingEvent.None) =>
        new(TransitionKind.Transition, status, reason, outgoing);
}

/// <summary>
/// The transfer saga as a pure function: (current status, incoming Account Service event) -> decision.
/// No DB, no Kafka, no clock: easy to unit test every cell of the table in
/// docs/adr/0001-event-contracts.md section 6.
/// </summary>
/// <remarks>
/// Why a table and not just "debited -> DEBITED, credited -> COMPLETED": the five result events are on five
/// different topics. Kafka orders messages only inside one partition of one topic, so <c>account.credited</c>
/// can be consumed before <c>account.debited</c> of the same transfer. Every (status, event) pair therefore needs
/// an answer. COMPLETED and FAILED are absorbing: once there, nothing moves the transfer again.
/// </remarks>
public static class TransferStateMachine
{
    private static readonly TransferStatus[] AllStatuses = Enum.GetValues<TransferStatus>();

    public static TransitionDecision Evaluate(TransferStatus current, IntegrationEvent evt) => evt switch
    {
        AccountDebited => current switch
        {
            TransferStatus.Pending => TransitionDecision.To(TransferStatus.Debited),
            TransferStatus.Debited => TransitionDecision.Duplicate,
            // REFUNDING / COMPLETED / FAILED: credit-failed, credited or refunded already overtook this event.
            _ => TransitionDecision.Late,
        },

        AccountDebitFailed failed => current switch
        {
            TransferStatus.Pending => TransitionDecision.To(TransferStatus.Failed, failed.Reason, OutgoingEvent.TransferFailed),
            TransferStatus.Failed => TransitionDecision.Duplicate,
            // A debit cannot both fail and succeed (ledger unique index in Account Service, ADR 0002).
            _ => TransitionDecision.Impossible,
        },

        AccountCredited => current switch
        {
            // From PENDING: credited arrived before debited. The money did move, so COMPLETED is correct.
            TransferStatus.Pending or TransferStatus.Debited =>
                TransitionDecision.To(TransferStatus.Completed, outgoing: OutgoingEvent.TransferCompleted),
            TransferStatus.Completed => TransitionDecision.Duplicate,
            // REFUNDING / FAILED: a credit cannot both fail and succeed.
            _ => TransitionDecision.Impossible,
        },

        AccountCreditFailed failed => current switch
        {
            // From PENDING: credit-failed arrived before debited. Record the reason now; FAILED waits for the refund.
            TransferStatus.Pending or TransferStatus.Debited => TransitionDecision.To(TransferStatus.Refunding, failed.Reason),
            TransferStatus.Refunding => TransitionDecision.Duplicate,
            // FAILED: account.refunded overtook this event and already finished the saga.
            TransferStatus.Failed => TransitionDecision.Late,
            _ => TransitionDecision.Impossible,
        },

        AccountRefunded refunded => current switch
        {
            // From PENDING or DEBITED: refunded overtook debited and/or credit-failed. AccountRefunded carries
            // its own reason exactly for this case (ADR 0001 section 5).
            TransferStatus.Pending or TransferStatus.Debited or TransferStatus.Refunding =>
                TransitionDecision.To(TransferStatus.Failed, refunded.Reason, OutgoingEvent.TransferFailed),
            TransferStatus.Failed => TransitionDecision.Duplicate,
            _ => TransitionDecision.Impossible,
        },

        _ => throw new ArgumentException($"Transfer Service does not handle {evt.EventType}.", nameof(evt)),
    };

    /// <summary>
    /// All statuses from which <paramref name="evt"/> leads to the same <paramref name="decision"/>.
    /// Used as the <c>WHERE status IN (...)</c> of the conditional UPDATE (ADR 0002 section 4): if another
    /// consumer changed the row in the meantime to a status that still allows this transition, the UPDATE still
    /// succeeds; otherwise it touches 0 rows and the caller re-evaluates.
    /// </summary>
    public static IReadOnlyList<TransferStatus> AllowedFrom(IntegrationEvent evt, TransitionDecision decision) =>
        [.. AllStatuses.Where(s => Evaluate(s, evt) == decision)];
}
