using TransferMoney.Shared.Contracts;
using TransferMoney.Shared.Kafka;
using TransferMoney.TransferService.Saga;

namespace TransferMoney.TransferService.Consumers;

/// <summary>Consumer group ids of Transfer Service.</summary>
public static class ConsumerGroups
{
    /// <summary>
    /// Service part of the group ids. Shared by every instance of Transfer Service so they split partitions
    /// instead of all reading everything.
    /// </summary>
    public const string Service = "transfer-service";
}

/// <summary>
/// Handler for the five Account Service result topics (<c>account.debited</c>, <c>account.debit-failed</c>,
/// <c>account.credited</c>, <c>account.credit-failed</c>, <c>account.refunded</c>). Each topic gets its own consumer
/// (one event type per topic, ADR 0001) in its own consumer group, e.g. "transfer-service.account-debited"
/// (<see cref="ConsumerGroupNames"/>), plus a retry consumer of <c>&lt;topic&gt;.retry</c> running this same handler
/// (ADR 0004). Run two TransferService instances and Kafka splits the partitions of every topic between them,
/// and a rebalance of one topic's group does not pause the other four.
/// </summary>
/// <remarks>
/// The logic lives in <see cref="TransferEventHandler"/>; this class only adapts it to <see cref="IKafkaHandler{TEvent}"/>.
/// Offsets are committed by the worker after the handler returns, i.e. after the handler's DB transaction
/// (inbox mark + status UPDATE + outbox) committed (at-least-once delivery, deduplicated by processed_messages).
/// A no-op (late or duplicate event) also returns normally and is committed; only real errors (DB down, ...) throw
/// and go through the retry topic / DLQ.
/// </remarks>
public sealed class AccountResultHandler<TEvent>(TransferEventHandler handler) : IKafkaHandler<TEvent>
    where TEvent : IntegrationEvent
{
    // context.ConsumerGroup is always the main group (also on the retry topic), so the inbox sees one name.
    public Task HandleAsync(TEvent evt, KafkaMessageContext context, CancellationToken ct) =>
        handler.HandleAsync(evt, context.ConsumerGroup, ct);
}
