namespace TransferMoney.Shared.Contracts;

// Saga events. CorrelationId = transferId for all of them.
// Each record lists its topic and message key; see docs/PLAN.md section 3-4.

/// <summary>A transfer was accepted by the API. Topic: transfer.requested, key: FromAccountId.</summary>
public sealed record TransferRequested : IntegrationEvent
{
    public required Guid FromAccountId { get; init; }
    public required Guid ToAccountId { get; init; }
    public required decimal Amount { get; init; }
}

/// <summary>Money was taken from the source account. Topic: account.debited, key: transferId.</summary>
public sealed record AccountDebited : IntegrationEvent
{
    public required Guid AccountId { get; init; }
    public required decimal Amount { get; init; }
}

/// <summary>Debit rejected (insufficient funds, account missing or locked). Topic: account.debit-failed, key: transferId.</summary>
public sealed record AccountDebitFailed : IntegrationEvent
{
    public required Guid AccountId { get; init; }
    public required decimal Amount { get; init; }
    public required string Reason { get; init; }
}

/// <summary>
/// Command to credit the destination account, sent after a successful debit.
/// Topic: account.credit-requested, key: ToAccountId (credits to one account stay in order within this topic;
/// debits and refunds of the same account are on other topics, see docs/adr/0002-balance-concurrency.md).
/// </summary>
public sealed record CreditRequested : IntegrationEvent
{
    public required Guid FromAccountId { get; init; }
    public required Guid ToAccountId { get; init; }
    public required decimal Amount { get; init; }
}

/// <summary>Money was added to the destination account. Topic: account.credited, key: transferId.</summary>
public sealed record AccountCredited : IntegrationEvent
{
    public required Guid AccountId { get; init; }
    public required decimal Amount { get; init; }
}

/// <summary>
/// Credit rejected (destination missing or locked). The source was already debited, so a
/// <see cref="RefundRequested"/> is published together with this event. Topic: account.credit-failed, key: transferId.
/// </summary>
public sealed record AccountCreditFailed : IntegrationEvent
{
    public required Guid AccountId { get; init; }
    public required Guid FromAccountId { get; init; }
    public required decimal Amount { get; init; }
    public required string Reason { get; init; }
}

/// <summary>
/// Compensation command: give the money back to the source account.
/// Topic: account.refund-requested, key: AccountId (= fromAccountId).
/// </summary>
public sealed record RefundRequested : IntegrationEvent
{
    public required Guid AccountId { get; init; }
    public required decimal Amount { get; init; }
    public required string Reason { get; init; }
}

/// <summary>
/// Compensation done: source account got its money back. Topic: account.refunded, key: transferId.
/// <see cref="Reason"/> is copied from <see cref="RefundRequested.Reason"/>, so Transfer Service can move the
/// transfer to FAILED with a failure reason even if this event arrives before <see cref="AccountCreditFailed"/>.
/// </summary>
public sealed record AccountRefunded : IntegrationEvent
{
    public required Guid AccountId { get; init; }
    public required decimal Amount { get; init; }
    public required string Reason { get; init; }
}

/// <summary>Final success. Topic: transfer.completed, key: transferId.</summary>
public sealed record TransferCompleted : IntegrationEvent
{
    public required Guid FromAccountId { get; init; }
    public required Guid ToAccountId { get; init; }
    public required decimal Amount { get; init; }
}

/// <summary>Final failure (after refund if one was needed). Topic: transfer.failed, key: transferId.</summary>
public sealed record TransferFailed : IntegrationEvent
{
    public required Guid FromAccountId { get; init; }
    public required Guid ToAccountId { get; init; }
    public required decimal Amount { get; init; }
    public required string Reason { get; init; }
}
