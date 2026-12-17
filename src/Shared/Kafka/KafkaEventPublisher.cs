using Confluent.Kafka;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using TransferMoney.Shared.Contracts;

namespace TransferMoney.Shared.Kafka;

/// <summary>
/// <see cref="IEventPublisher"/> backed by one long-lived Confluent.Kafka producer.
/// </summary>
/// <remarks>
/// <para>Register as a singleton (<see cref="KafkaServiceCollectionExtensions.AddKafkaPublisher"/>): a producer
/// is thread-safe and expensive to create (connections, buffers, the idempotence producer id),
/// so the whole service shares one.</para>
/// <para><b>Do not call this right after a DB commit.</b> "Commit, then publish" is the dual-write problem:
/// if the process crashes (or Kafka is down) between the two, the DB has changed but the event is never sent.
/// Business code writes events to the transactional outbox instead (<c>IOutbox</c>, same DB transaction as the
/// business change); <c>OutboxPublisher</c> sends them later through <see cref="IRawKafkaProducer"/> and retries
/// until the broker has acknowledged them.</para>
/// </remarks>
public sealed class KafkaEventPublisher : IEventPublisher, IRawKafkaProducer, IDisposable
{
    private static readonly TimeSpan FlushTimeout = TimeSpan.FromSeconds(10);

    private readonly IProducer<string, byte[]> _producer;
    private readonly ILogger<KafkaEventPublisher> _logger;
    private bool _disposed;

    public KafkaEventPublisher(IOptions<KafkaOptions> options, ILogger<KafkaEventPublisher> logger)
    {
        _logger = logger;

        // Shared defaults: EnableIdempotence = true, Acks = All, murmur2 partitioner (see KafkaConfigFactory).
        _producer = new ProducerBuilder<string, byte[]>(options.Value.CreateProducerConfig())
            // Background errors (e.g. broker unreachable). The client keeps retrying by itself;
            // a message only fails once its delivery timeout expires, and then ProduceAsync throws.
            .SetErrorHandler((_, error) =>
                _logger.LogWarning("Kafka producer error {Code}: {Reason} (fatal={IsFatal})",
                    error.Code, error.Reason, error.IsFatal))
            .Build();
    }

    /// <inheritdoc />
    public Task PublishAsync(IntegrationEvent evt, string key, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(evt);
        return ProduceAsync(EventTypes.TopicOf(evt), key, EventSerializer.Serialize(evt), evt.EventType, ct);
    }

    /// <inheritdoc />
    public async Task ProduceAsync(string topic, string key, byte[] value, string eventType, CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(topic);
        ArgumentException.ThrowIfNullOrEmpty(key);
        ArgumentNullException.ThrowIfNull(value);
        ArgumentException.ThrowIfNullOrEmpty(eventType);

        var message = new Message<string, byte[]>
        {
            Key = key,
            Value = value,
            // Header duplicates the payload's eventType so a consumer (or a human in Kafka UI)
            // can see what the message is without parsing the JSON.
            Headers = new Headers { { MessageHeaders.EventType, System.Text.Encoding.UTF8.GetBytes(eventType) } },
        };

        // ProduceAsync completes when the broker has acknowledged the write (Acks=All), so after this
        // line the message is durably stored in Kafka. Produce() (fire-and-forget + callback) is faster,
        // but then the caller would not know whether the message was really sent.
        var result = await _producer.ProduceAsync(topic, message, ct);

        _logger.LogDebug(
            "Produced {EventType} to {Topic} [partition {Partition}] @ offset {Offset}, key={Key}",
            eventType, result.Topic, result.Partition.Value, result.Offset.Value, key);
    }

    /// <inheritdoc />
    public async Task ProduceAsync(string topic, Message<string, byte[]> message, CancellationToken ct = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(topic);
        ArgumentNullException.ThrowIfNull(message);

        var result = await _producer.ProduceAsync(topic, message, ct);

        _logger.LogDebug("Produced copy to {Topic} [partition {Partition}] @ offset {Offset}, key={Key}",
            result.Topic, result.Partition.Value, result.Offset.Value, message.Key);
    }

    /// <summary>Flushes messages still in the producer's buffer, then releases the native client.</summary>
    public void Dispose()
    {
        if (_disposed)
        {
            return;
        }

        _disposed = true;

        // Normally nothing is pending because every call awaits its delivery, but a call that was
        // cancelled may have left a message in the buffer. Give it a short chance to go out.
        _producer.Flush(FlushTimeout);
        _producer.Dispose();
    }
}
