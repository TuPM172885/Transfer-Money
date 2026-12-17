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
/// <para><b>Phase 2 limitation — the "dual write" problem.</b> Callers publish right after committing their
/// DB transaction. Those are two separate writes: if the process crashes (or Kafka is down) between the
/// commit and the publish, the DB says "PENDING" but the event is never sent and the saga is stuck.
/// Phase 3 fixes this with the transactional outbox: the event is written to <c>outbox_messages</c> in the
/// same DB transaction, and a background publisher sends it later (and retries until it succeeds).</para>
/// </remarks>
public sealed class KafkaEventPublisher : IEventPublisher, IDisposable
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
    public async Task PublishAsync(IntegrationEvent evt, string key, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(evt);
        ArgumentException.ThrowIfNullOrEmpty(key);

        var topic = EventTypes.TopicOf(evt);
        var message = new Message<string, byte[]>
        {
            Key = key,
            Value = EventSerializer.Serialize(evt),
            // Header duplicates the payload's eventType so a consumer (or a human in Kafka UI)
            // can see what the message is without parsing the JSON.
            Headers = new Headers { { MessageHeaders.EventType, System.Text.Encoding.UTF8.GetBytes(evt.EventType) } },
        };

        // ProduceAsync completes when the broker has acknowledged the write (Acks=All), so after this
        // line the event is durably stored in Kafka. Produce() (fire-and-forget + callback) is faster,
        // but then the caller would not know whether the event was really sent.
        var result = await _producer.ProduceAsync(topic, message, ct);

        _logger.LogDebug(
            "Published {EventType} {EventId} to {Topic} [partition {Partition}] @ offset {Offset}, key={Key}",
            evt.EventType, evt.EventId, result.Topic, result.Partition.Value, result.Offset.Value, key);
    }

    /// <summary>Flushes messages still in the producer's buffer, then releases the native client.</summary>
    public void Dispose()
    {
        if (_disposed)
        {
            return;
        }

        _disposed = true;

        // Normally nothing is pending because PublishAsync awaits every delivery, but a call that was
        // cancelled may have left a message in the buffer. Give it a short chance to go out.
        _producer.Flush(FlushTimeout);
        _producer.Dispose();
    }
}
