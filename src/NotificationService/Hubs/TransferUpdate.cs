namespace TransferMoney.NotificationService.Hubs;

/// <summary>
/// Payload of the <c>TransferUpdated</c> push. SignalR's JSON protocol serializes it camelCase:
/// <c>{ transferId, status, reason, fromAccountId, toAccountId, amount, occurredAt }</c>.
/// </summary>
/// <remarks>
/// Fields an event does not carry are null, e.g. <c>account.debited</c> has no destination account, so a DEBITED
/// update has <c>toAccountId = null</c>. The client should merge updates by <see cref="TransferId"/> and keep the
/// fields it already knows.
/// </remarks>
/// <param name="TransferId">The saga's correlation id.</param>
/// <param name="Status">DEBITED, REFUNDING, COMPLETED or FAILED (see <see cref="TransferStatuses"/>).</param>
/// <param name="Reason">Failure reason (REFUNDING, FAILED), otherwise null.</param>
/// <param name="FromAccountId">Source account, if the event carries it.</param>
/// <param name="ToAccountId">Destination account, if the event carries it.</param>
/// <param name="Amount">Amount, as a JSON number (decimal, never double).</param>
/// <param name="OccurredAt">When the event happened (from the event, not when it was pushed).</param>
public sealed record TransferUpdate(
    Guid TransferId,
    string Status,
    string? Reason,
    Guid? FromAccountId,
    Guid? ToAccountId,
    decimal Amount,
    DateTimeOffset OccurredAt);

/// <summary>Values of <see cref="TransferUpdate.Status"/>.</summary>
public static class TransferStatuses
{
    public const string Debited = "DEBITED";
    public const string Refunding = "REFUNDING";
    public const string Completed = "COMPLETED";
    public const string Failed = "FAILED";
}
