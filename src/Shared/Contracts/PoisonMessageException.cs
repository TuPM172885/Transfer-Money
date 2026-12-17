namespace TransferMoney.Shared.Contracts;

/// <summary>
/// Thrown by a handler when a message can never be processed, however often it is retried
/// (e.g. a <c>CreditRequested</c> with an amount &lt;= 0 that passed deserialization).
/// The consumer worker sends such a message straight to <c>&lt;topic&gt;.dlq</c>, without in-place retries
/// or retry rounds, exactly like <see cref="System.Text.Json.JsonException"/> and
/// <see cref="UnknownEventTypeException"/>. See docs/adr/0004-retry-and-dlq.md.
/// </summary>
/// <remarks>
/// Throwing it rolls back the handler's DB transaction, so the message is not marked in <c>processed_messages</c>
/// and can be replayed from the DLQ after the cause is fixed. Do not use it for business outcomes that have an
/// event (insufficient funds → <c>AccountDebitFailed</c>), nor for transient errors (DB down → normal retry).
/// </remarks>
public sealed class PoisonMessageException(string message, Exception? innerException = null)
    : Exception(message, innerException);
