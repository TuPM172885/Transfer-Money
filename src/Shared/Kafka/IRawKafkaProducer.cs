namespace TransferMoney.Shared.Kafka;

/// <summary>
/// Sends an already-serialized message. Used by the outbox publisher, which stores the event as bytes in
/// <c>outbox_messages</c> and must send exactly those bytes (same <c>eventId</c>) on every retry.
/// Register with <see cref="KafkaServiceCollectionExtensions.AddKafkaPublisher"/>; it shares the one
/// producer of <see cref="KafkaEventPublisher"/>.
/// </summary>
public interface IRawKafkaProducer
{
    /// <summary>Sends the message and waits until the broker has acknowledged it (Acks=All).</summary>
    /// <param name="topic">Target topic (stored in the outbox row, originally from <c>EventTypes.TopicOf</c>).</param>
    /// <param name="key">Message key, e.g. a GUID in "D" format.</param>
    /// <param name="value">The JSON payload, sent unchanged.</param>
    /// <param name="eventType">Written to the <c>eventType</c> header.</param>
    /// <param name="ct">Cancels waiting for the acknowledgement. The message may still be delivered.</param>
    /// <exception cref="Confluent.Kafka.ProduceException{TKey, TValue}">Delivery failed.</exception>
    Task ProduceAsync(string topic, string key, byte[] value, string eventType, CancellationToken ct = default);
}
