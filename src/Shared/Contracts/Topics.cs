namespace TransferMoney.Shared.Contracts;

/// <summary>A Kafka topic and the number of partitions it is created with.</summary>
public sealed record TopicDefinition(string Name, int Partitions, string Key);

/// <summary>
/// Kafka topic names. Source of truth: docs/PLAN.md section 4 and docs/adr/0001-event-contracts.md.
/// Each domain topic carries exactly one event type (see <see cref="EventTypes"/>).
/// Never hard-code topic strings elsewhere; use these constants.
/// </summary>
public static class Topics
{
    // Transfer -> Account. Key: fromAccountId.
    public const string TransferRequested = "transfer.requested";

    // Account -> Account. Key: toAccountId.
    public const string CreditRequested = "account.credit-requested";

    // Account -> Account (compensation). Key: fromAccountId.
    public const string RefundRequested = "account.refund-requested";

    // Account -> Transfer. Key: transferId.
    public const string AccountDebited = "account.debited";
    public const string AccountDebitFailed = "account.debit-failed";
    public const string AccountCredited = "account.credited";
    public const string AccountCreditFailed = "account.credit-failed";
    public const string AccountRefunded = "account.refunded";

    // Transfer -> Notification. Key: transferId.
    public const string TransferCompleted = "transfer.completed";
    public const string TransferFailed = "transfer.failed";

    // Error handling for transfer.requested. Messages are copied byte-for-byte, original key kept.
    public const string TransferRequestedRetry = "transfer.requested.retry";
    public const string TransferRequestedDlq = "transfer.requested.dlq";

    // Phase 1 "Hello Kafka" console demo. Key: optional (demo sends with and without key).
    public const string DemoHello = "demo.hello";

    /// <summary>All topics with their partition counts, e.g. for topic-creation tooling and tests.</summary>
    public static IReadOnlyList<TopicDefinition> All { get; } =
    [
        new(TransferRequested, 3, "fromAccountId"),
        new(CreditRequested, 3, "toAccountId"),
        new(RefundRequested, 3, "fromAccountId"),
        new(AccountDebited, 3, "transferId"),
        new(AccountDebitFailed, 3, "transferId"),
        new(AccountCredited, 3, "transferId"),
        new(AccountCreditFailed, 3, "transferId"),
        new(AccountRefunded, 3, "transferId"),
        new(TransferCompleted, 3, "transferId"),
        new(TransferFailed, 3, "transferId"),
        new(TransferRequestedRetry, 1, "original key"),
        new(TransferRequestedDlq, 1, "original key"),
        new(DemoHello, 3, "optional"),
    ];
}

/// <summary>Kafka header names used across services.</summary>
public static class MessageHeaders
{
    /// <summary>Same value as the payload's <c>eventType</c>; lets a consumer route without parsing JSON.</summary>
    public const string EventType = "eventType";

    /// <summary>Topic the message was first published to (set on retry/DLQ copies).</summary>
    public const string OriginalTopic = "x-original-topic";

    /// <summary>How many times processing has been retried (set on retry/DLQ copies).</summary>
    public const string RetryCount = "x-retry-count";

    /// <summary>Last error message (set on retry/DLQ copies).</summary>
    public const string Error = "x-error";
}
