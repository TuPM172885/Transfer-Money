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

    // Error handling (ADR 0004). Every consumed topic <t> has <t>.retry and <t>.dlq, 1 partition each.
    // They hold byte-for-byte copies of the original message (original key and headers kept,
    // plus the x-* headers in MessageHeaders). Use RetryOf(topic) / DlqOf(topic) instead of these
    // constants when the topic is a variable (e.g. in KafkaConsumerWorker).
    public const string TransferRequestedRetry = "transfer.requested.retry";
    public const string TransferRequestedDlq = "transfer.requested.dlq";
    public const string CreditRequestedRetry = "account.credit-requested.retry";
    public const string CreditRequestedDlq = "account.credit-requested.dlq";
    public const string RefundRequestedRetry = "account.refund-requested.retry";
    public const string RefundRequestedDlq = "account.refund-requested.dlq";
    public const string AccountDebitedRetry = "account.debited.retry";
    public const string AccountDebitedDlq = "account.debited.dlq";
    public const string AccountDebitFailedRetry = "account.debit-failed.retry";
    public const string AccountDebitFailedDlq = "account.debit-failed.dlq";
    public const string AccountCreditedRetry = "account.credited.retry";
    public const string AccountCreditedDlq = "account.credited.dlq";
    public const string AccountCreditFailedRetry = "account.credit-failed.retry";
    public const string AccountCreditFailedDlq = "account.credit-failed.dlq";
    public const string AccountRefundedRetry = "account.refunded.retry";
    public const string AccountRefundedDlq = "account.refunded.dlq";
    public const string TransferCompletedRetry = "transfer.completed.retry";
    public const string TransferCompletedDlq = "transfer.completed.dlq";
    public const string TransferFailedRetry = "transfer.failed.retry";
    public const string TransferFailedDlq = "transfer.failed.dlq";

    // Private: every public constant of this class must be a topic in All (see TopicsTests).
    private const string RetrySuffix = ".retry";
    private const string DlqSuffix = ".dlq";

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
        new(CreditRequestedRetry, 1, "original key"),
        new(CreditRequestedDlq, 1, "original key"),
        new(RefundRequestedRetry, 1, "original key"),
        new(RefundRequestedDlq, 1, "original key"),
        new(AccountDebitedRetry, 1, "original key"),
        new(AccountDebitedDlq, 1, "original key"),
        new(AccountDebitFailedRetry, 1, "original key"),
        new(AccountDebitFailedDlq, 1, "original key"),
        new(AccountCreditedRetry, 1, "original key"),
        new(AccountCreditedDlq, 1, "original key"),
        new(AccountCreditFailedRetry, 1, "original key"),
        new(AccountCreditFailedDlq, 1, "original key"),
        new(AccountRefundedRetry, 1, "original key"),
        new(AccountRefundedDlq, 1, "original key"),
        new(TransferCompletedRetry, 1, "original key"),
        new(TransferCompletedDlq, 1, "original key"),
        new(TransferFailedRetry, 1, "original key"),
        new(TransferFailedDlq, 1, "original key"),
        new(DemoHello, 3, "optional"),
    ];

    /// <summary>
    /// Domain topics that are consumed and therefore have a <c>.retry</c> and a <c>.dlq</c> topic
    /// (ADR 0004). Everything except the retry/DLQ topics themselves and <see cref="DemoHello"/>.
    /// </summary>
    public static IReadOnlyList<string> WithRetryAndDlq { get; } =
    [
        TransferRequested, CreditRequested, RefundRequested,
        AccountDebited, AccountDebitFailed, AccountCredited, AccountCreditFailed, AccountRefunded,
        TransferCompleted, TransferFailed,
    ];

    /// <summary>The retry topic of a consumed topic, e.g. <c>transfer.requested</c> → <c>transfer.requested.retry</c>.</summary>
    /// <exception cref="ArgumentException">The topic has no retry topic (not in <see cref="WithRetryAndDlq"/>).</exception>
    public static string RetryOf(string topic) => Check(topic) + RetrySuffix;

    /// <summary>The dead letter topic of a consumed topic, e.g. <c>transfer.requested</c> → <c>transfer.requested.dlq</c>.</summary>
    /// <exception cref="ArgumentException">The topic has no DLQ (not in <see cref="WithRetryAndDlq"/>).</exception>
    public static string DlqOf(string topic) => Check(topic) + DlqSuffix;

    private static string Check(string topic) =>
        WithRetryAndDlq.Contains(topic)
            ? topic
            : throw new ArgumentException($"Topic '{topic}' has no retry/DLQ topics (see Topics.WithRetryAndDlq).", nameof(topic));
}

/// <summary>
/// Kafka header names used across services. Header values are UTF-8 strings; numbers are written in
/// invariant culture decimal digits (e.g. <c>"2"</c>, <c>"1765960000000"</c>). See ADR 0004.
/// </summary>
/// <remarks>
/// A retry/DLQ copy keeps all original headers (e.g. <see cref="EventType"/>) and sets the <c>x-*</c> headers below.
/// Kafka allows duplicate header keys, so writers must remove an existing <c>x-*</c> header before adding it again
/// (<c>Headers.Remove(key)</c>). The <c>x-original-*</c> and <see cref="ConsumerGroup"/> headers are set once, when the
/// message leaves the original topic, and are never overwritten by later retry rounds.
/// </remarks>
public static class MessageHeaders
{
    /// <summary>Same value as the payload's <c>eventType</c>; lets a consumer route without parsing JSON.</summary>
    public const string EventType = "eventType";

    /// <summary>Topic the message was first published to, e.g. <c>transfer.requested</c> (set on retry/DLQ copies).</summary>
    public const string OriginalTopic = "x-original-topic";

    /// <summary>Partition of the message on <see cref="OriginalTopic"/> (set on retry/DLQ copies).</summary>
    public const string OriginalPartition = "x-original-partition";

    /// <summary>Offset of the message on <see cref="OriginalTopic"/> (set on retry/DLQ copies).</summary>
    public const string OriginalOffset = "x-original-offset";

    /// <summary>
    /// Consumer group of the main (non-retry) consumer that failed, e.g. <c>account-service.transfer-requested</c>.
    /// The retry consumer uses this name, not its own group id, for the inbox (<c>processed_messages</c>).
    /// </summary>
    public const string ConsumerGroup = "x-consumer-group";

    /// <summary>
    /// Retry round of this copy: 1 on the first copy to <c>.retry</c>, then 2, 3. On a DLQ copy: the number of retry
    /// rounds already done; 0 if it was poison on the original topic (poison found inside the retry worker keeps the
    /// round it was in).
    /// </summary>
    public const string RetryCount = "x-retry-count";

    /// <summary>Unix time in milliseconds before which the retry consumer must not process this copy.</summary>
    public const string RetryNotBefore = "x-retry-not-before";

    /// <summary>Last error message, truncated to 1000 characters (set on retry/DLQ copies).</summary>
    public const string Error = "x-error";

    /// <summary>Full CLR type name of the last exception, e.g. <c>System.Text.Json.JsonException</c>.</summary>
    public const string ErrorType = "x-error-type";
}
