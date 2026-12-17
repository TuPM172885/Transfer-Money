using TransferMoney.Shared.Contracts;

namespace TransferMoney.Shared.Kafka;

/// <summary>
/// Publishes an <see cref="IntegrationEvent"/> to its Kafka topic.
/// Register with <see cref="KafkaServiceCollectionExtensions.AddKafkaPublisher"/>; inject as a singleton.
/// </summary>
public interface IEventPublisher
{
    /// <summary>
    /// Sends <paramref name="evt"/> and waits until the broker has acknowledged it (Acks=All).
    /// </summary>
    /// <param name="evt">The event. Its topic is looked up with <see cref="EventTypes.TopicOf"/>,
    /// so the caller never passes a topic string.</param>
    /// <param name="key">Message key, as in docs/PLAN.md section 4 (e.g. fromAccountId for
    /// <c>transfer.requested</c>, transferId for result events). Same key = same partition = ordered.
    /// Use <c>Guid.ToString()</c> or the <see cref="EventPublisherExtensions.PublishAsync"/> overload taking a Guid.</param>
    /// <param name="ct">Cancels waiting for the acknowledgement. The message may still be delivered.</param>
    /// <exception cref="Confluent.Kafka.ProduceException{TKey, TValue}">Delivery failed (broker down for
    /// longer than the producer's delivery timeout, topic missing, ...).</exception>
    Task PublishAsync(IntegrationEvent evt, string key, CancellationToken ct = default);
}

/// <summary>Convenience overloads for <see cref="IEventPublisher"/>.</summary>
public static class EventPublisherExtensions
{
    /// <summary>Same as <see cref="IEventPublisher.PublishAsync"/> with a GUID key written in "D" format
    /// (<c>xxxxxxxx-xxxx-...</c>), the format ADR 0001 section 3 uses for every key.</summary>
    public static Task PublishAsync(this IEventPublisher publisher, IntegrationEvent evt, Guid key,
        CancellationToken ct = default) =>
        publisher.PublishAsync(evt, key.ToString("D"), ct);
}
