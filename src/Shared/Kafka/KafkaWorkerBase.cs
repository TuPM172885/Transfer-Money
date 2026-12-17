using System.Globalization;
using System.Text;
using System.Text.Json;
using Confluent.Kafka;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using TransferMoney.Shared.Contracts;

namespace TransferMoney.Shared.Kafka;

/// <summary>
/// What the main worker (<see cref="KafkaConsumerWorker{TEvent}"/>) and the retry worker
/// (<see cref="KafkaRetryWorker{TEvent}"/>) have in common: the consume loop, deserialization, one DI scope per
/// message, copying a failed message to <c>.retry</c>/<c>.dlq</c>, commit. Only the error policy differs.
/// </summary>
/// <typeparam name="TEvent">Event type of the topic (one event type per topic, ADR 0001).</typeparam>
public abstract class KafkaWorkerBase<TEvent> : BackgroundService
    where TEvent : IntegrationEvent
{
    /// <summary>Max length of the <c>x-error</c> header (ADR 0004 section 3).</summary>
    private const int MaxErrorLength = 1000;

    private readonly IServiceScopeFactory _scopeFactory;
    private readonly IRawKafkaProducer _producer;
    private readonly KafkaOptions _options;

    /// <param name="registration">Topic, groups and handler of this consumer.</param>
    /// <param name="subscribedTopic">The topic this worker reads (original or <c>.retry</c>).</param>
    /// <param name="kafkaGroupId">The Kafka consumer group of this worker (main or <c>-retry</c> group).</param>
    /// <param name="scopeFactory">Creates one DI scope per message.</param>
    /// <param name="producer">Sends the retry/DLQ copies.</param>
    /// <param name="options">Kafka settings, including <see cref="KafkaOptions.Retry"/>.</param>
    /// <param name="logger">Logger of this worker.</param>
    protected KafkaWorkerBase(
        KafkaConsumerRegistration registration,
        string subscribedTopic,
        string kafkaGroupId,
        IServiceScopeFactory scopeFactory,
        IRawKafkaProducer producer,
        KafkaOptions options,
        ILogger logger)
    {
        Registration = registration;
        SubscribedTopic = subscribedTopic;
        KafkaGroupId = kafkaGroupId;
        _scopeFactory = scopeFactory;
        _producer = producer;
        _options = options;
        Logger = logger;
    }

    protected KafkaConsumerRegistration Registration { get; }

    protected string SubscribedTopic { get; }

    protected string KafkaGroupId { get; }

    protected KafkaRetryOptions RetryOptions => _options.Retry;

    protected ILogger Logger { get; }

    /// <summary>
    /// Poison <b>during deserialization</b>: the payload is not valid JSON / not a known event. Retrying can never fix
    /// that, so the message goes straight to the DLQ (ADR 0004 section 4.1). Use only around <see cref="Deserialize"/>.
    /// </summary>
    protected static bool IsPoison(Exception ex) =>
        ex is JsonException or UnknownEventTypeException or PoisonMessageException;

    /// <summary>
    /// Poison <b>thrown by the handler</b>: only <see cref="PoisonMessageException"/> says "never retry". Any other
    /// exception, even a <see cref="JsonException"/> from e.g. a downstream call, is a normal failure and is retried.
    /// </summary>
    protected static bool IsHandlerPoison(Exception ex) => ex is PoisonMessageException;

    /// <summary>Next message, or null when there is none for now (only with a timeout).</summary>
    protected abstract ConsumeResult<string, byte[]>? ConsumeNext(IConsumer<string, byte[]> consumer, CancellationToken ct);

    /// <summary>Applies this worker's policy to one message. Must commit, or seek back, before returning.</summary>
    protected abstract Task ProcessAsync(IConsumer<string, byte[]> consumer, ConsumeResult<string, byte[]> result, CancellationToken ct);

    /// <summary>Called when partitions are revoked or lost, to forget per-partition state.</summary>
    protected virtual void OnPartitionsRemoved(IConsumer<string, byte[]> consumer, IReadOnlyList<TopicPartition> partitions)
    {
    }

    /// <summary>Called when partitions are assigned (at start and after every rebalance).</summary>
    protected virtual void OnPartitionsAssigned(IConsumer<string, byte[]> consumer, IReadOnlyList<TopicPartition> partitions)
    {
    }

    /// <inheritdoc />
    protected override Task ExecuteAsync(CancellationToken stoppingToken) =>
        // Consume() is a blocking call, so the loop must not run on the thread that starts the host,
        // otherwise app startup (and every other hosted service) would wait for the first message.
        // Task.Run puts it on a thread-pool thread; one blocked thread per consumer is fine here.
        Task.Run(() => ConsumeLoopAsync(stoppingToken), stoppingToken);

    private async Task ConsumeLoopAsync(CancellationToken ct)
    {
        using var consumer = BuildConsumer();
        consumer.Subscribe(SubscribedTopic);
        Logger.LogInformation("Consuming {Topic} as group {GroupId}", SubscribedTopic, KafkaGroupId);

        try
        {
            while (!ct.IsCancellationRequested)
            {
                ConsumeResult<string, byte[]>? result;
                try
                {
                    // Also where rebalance callbacks run.
                    result = ConsumeNext(consumer, ct);
                }
                catch (ConsumeException ex) when (!ex.Error.IsFatal)
                {
                    // E.g. UnknownTopicOrPart when the topic was not created yet. The consumer is still
                    // usable, so wait a moment and keep going.
                    Logger.LogWarning("Consume error on {Topic}: {Code} {Reason}", SubscribedTopic, ex.Error.Code, ex.Error.Reason);
                    await Task.Delay(TimeSpan.FromSeconds(1), ct);
                    continue;
                }

                if (result is null)
                {
                    continue;
                }

                // Every log line written while handling this message (also inside the handler) carries these properties.
                using (Logger.BeginScope("{Topic} [{Partition}] @ {Offset}", result.Topic, result.Partition.Value, result.Offset.Value))
                {
                    await ProcessAsync(consumer, result, ct);
                }
            }
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            // Host is stopping: fall through to Close(). Nothing is committed or copied for the current message.
        }
        catch (ConsumeException ex)
        {
            // Only fatal errors reach this point: this consumer instance is unusable. Rethrowing lets
            // the host stop instead of keeping a service alive that silently consumes nothing.
            Logger.LogCritical(ex, "Fatal consume error on {Topic}: {Code} {Reason}", SubscribedTopic, ex.Error.Code, ex.Error.Reason);
            throw;
        }
        finally
        {
            // Close() leaves the group right away, so the other instances get our partitions now
            // instead of after the session timeout (~45 s). Uncommitted messages are re-read by them.
            Logger.LogInformation("Closing consumer for {Topic} (leaving group {GroupId})", SubscribedTopic, KafkaGroupId);
            try
            {
                consumer.Close();
            }
            catch (Exception closeEx)
            {
                // Never let a failing Close() replace the exception that got us here (e.g. a fatal error).
                Logger.LogWarning(closeEx, "Error while closing consumer for {Topic}", SubscribedTopic);
            }
        }
    }

    /// <summary>Deserializes the payload. A null value (tombstone) becomes an empty payload and fails as well.</summary>
    /// <exception cref="JsonException">Not JSON, or a required field is missing.</exception>
    /// <exception cref="UnknownEventTypeException">Unknown <c>eventType</c>.</exception>
    protected static TEvent Deserialize(ConsumeResult<string, byte[]> result) =>
        EventSerializer.Deserialize<TEvent>(result.Message.Value);

    /// <summary>Runs the handler in a DI scope of its own (fresh DbContext, disposed right after).</summary>
    protected async Task InvokeHandlerAsync(TEvent evt, ConsumeResult<string, byte[]> result, string inboxGroup, int retryRound, CancellationToken ct)
    {
        await using var scope = _scopeFactory.CreateAsyncScope();
        var handler = (IKafkaHandler<TEvent>)scope.ServiceProvider.GetRequiredService(Registration.HandlerType);
        await handler.HandleAsync(evt, new KafkaMessageContext(inboxGroup, result, retryRound), ct);
    }

    /// <summary>
    /// Copies the consumed message byte-for-byte (value, key, all headers) to <paramref name="targetTopic"/> and sets
    /// the <c>x-*</c> headers of ADR 0004 section 3. Waits for the broker's ack: only then may the caller commit.
    /// </summary>
    /// <param name="targetTopic"><c>&lt;topic&gt;.retry</c> or <c>&lt;topic&gt;.dlq</c>.</param>
    /// <param name="result">The message that failed.</param>
    /// <param name="error">The last exception.</param>
    /// <param name="retryCount">Value of <c>x-retry-count</c> on the copy.</param>
    /// <param name="notBefore">Value of <c>x-retry-not-before</c> (retry copies only).</param>
    /// <param name="ct">Host shutdown.</param>
    /// <returns>false if the copy could not be sent (the caller must then not commit).</returns>
    protected async Task<bool> TrySendCopyAsync(
        string targetTopic,
        ConsumeResult<string, byte[]> result,
        Exception error,
        int retryCount,
        DateTimeOffset? notBefore,
        CancellationToken ct)
    {
        var headers = new Headers();
        foreach (var header in result.Message.Headers ?? [])
        {
            headers.Add(header.Key, header.GetValueBytes());
        }

        // x-original-* and x-consumer-group are written once, when the message leaves the original topic.
        // A copy read from the retry topic already has them and keeps them.
        if (result.Topic == Registration.Topic)
        {
            Set(headers, MessageHeaders.OriginalTopic, result.Topic);
            Set(headers, MessageHeaders.OriginalPartition, result.Partition.Value.ToString(CultureInfo.InvariantCulture));
            Set(headers, MessageHeaders.OriginalOffset, result.Offset.Value.ToString(CultureInfo.InvariantCulture));
            Set(headers, MessageHeaders.ConsumerGroup, Registration.MainGroupId);
        }

        Set(headers, MessageHeaders.RetryCount, retryCount.ToString(CultureInfo.InvariantCulture));
        if (notBefore is { } nb)
        {
            Set(headers, MessageHeaders.RetryNotBefore, nb.ToUnixTimeMilliseconds().ToString(CultureInfo.InvariantCulture));
        }
        else
        {
            headers.Remove(MessageHeaders.RetryNotBefore);
        }

        var message = error.Message.Length > MaxErrorLength ? error.Message[..MaxErrorLength] : error.Message;
        Set(headers, MessageHeaders.Error, message);
        Set(headers, MessageHeaders.ErrorType, error.GetType().FullName ?? error.GetType().Name);

        try
        {
            // Same key as the original (the retry/DLQ topics have 1 partition, the key is kept for humans and replay).
            // Direct produce, not via the outbox: this is a copy of an existing message, not a new domain event.
            await _producer.ProduceAsync(targetTopic, new Message<string, byte[]>
            {
                Key = result.Message.Key,
                Value = result.Message.Value,
                Headers = headers,
            }, ct);
            return true;
        }
        catch (ProduceException<string, byte[]> ex)
        {
            Logger.LogError("Could not copy {TopicPartitionOffset} to {Target}: {Reason}; not committing, will try again",
                result.TopicPartitionOffset, targetTopic, ex.Error.Reason);
            return false;
        }
    }

    /// <summary>Kafka allows duplicate header keys, so remove the old value before adding the new one.</summary>
    private static void Set(Headers headers, string key, string value)
    {
        headers.Remove(key);
        headers.Add(key, Encoding.UTF8.GetBytes(value));
    }

    /// <summary>Reads a UTF-8 header as a long; null if missing or not a number.</summary>
    protected static long? ReadLongHeader(ConsumeResult<string, byte[]> result, string key) =>
        result.Message.Headers is { } h && h.TryGetLastBytes(key, out var bytes) &&
        long.TryParse(Encoding.UTF8.GetString(bytes), NumberStyles.Integer, CultureInfo.InvariantCulture, out var value)
            ? value
            : null;

    /// <summary>Reads a UTF-8 header as a string; null if missing.</summary>
    protected static string? ReadStringHeader(ConsumeResult<string, byte[]> result, string key) =>
        result.Message.Headers is { } h && h.TryGetLastBytes(key, out var bytes) ? Encoding.UTF8.GetString(bytes) : null;

    /// <summary>Commits offset + 1 of <paramref name="result"/>: "next message I want to read".</summary>
    protected void Commit(IConsumer<string, byte[]> consumer, ConsumeResult<string, byte[]> result)
    {
        try
        {
            consumer.Commit(result);
        }
        catch (KafkaException ex)
        {
            // Typically a rebalance took the partition away before the commit. The new owner re-reads
            // the message (at-least-once): a duplicate, which the idempotent handler must tolerate.
            Logger.LogWarning("Commit failed for {TopicPartitionOffset}: {Reason}", result.TopicPartitionOffset, ex.Error.Reason);
        }
    }

    /// <summary>Rewinds the partition so the next Consume() returns the same message again.</summary>
    protected void SeekBack(IConsumer<string, byte[]> consumer, ConsumeResult<string, byte[]> result)
    {
        try
        {
            // Seek (instead of retrying in a loop right here) keeps calling Consume(), so the consumer
            // stays a live group member (max.poll.interval.ms) and rebalances are still handled.
            consumer.Seek(result.TopicPartitionOffset);
        }
        catch (KafkaException ex)
        {
            // The partition was revoked in the meantime; its new owner starts from the last committed
            // offset, which is still before this message, so nothing is lost.
            Logger.LogWarning("Could not seek back {TopicPartitionOffset}: {Reason}", result.TopicPartitionOffset, ex.Error.Reason);
        }
    }

    private IConsumer<string, byte[]> BuildConsumer()
    {
        // Shared defaults: EnableAutoCommit = false, AutoOffsetReset = Earliest (see KafkaConfigFactory).
        var config = _options.CreateConsumerConfig(KafkaGroupId);
        if (Registration.AutoOffsetReset is { } reset)
        {
            // Per-consumer override (AddKafkaConsumer(..., autoOffsetReset)). Only used while the group has no
            // committed offset for a partition; once it has one, the consumer always resumes from there.
            config.AutoOffsetReset = reset;
        }

        return new ConsumerBuilder<string, byte[]>(config)
            // Partitions given to this instance (at start and after every rebalance).
            .SetPartitionsAssignedHandler((c, partitions) =>
            {
                Logger.LogInformation("{Topic}: partitions assigned {Partitions}", SubscribedTopic, Format(partitions));
                OnPartitionsAssigned(c, partitions);
            })
            // Partitions taken away cleanly (another instance joined/left, or we are closing).
            // We commit after every message, so there is nothing pending to commit here.
            .SetPartitionsRevokedHandler((c, partitions) =>
            {
                var tps = partitions.Select(p => p.TopicPartition).ToList();
                Logger.LogInformation("{Topic}: partitions revoked {Partitions}", SubscribedTopic, Format(tps));
                OnPartitionsRemoved(c, tps);
            })
            // Partitions lost without a clean revoke (e.g. session timeout): another instance may
            // already be processing them.
            .SetPartitionsLostHandler((c, partitions) =>
            {
                var tps = partitions.Select(p => p.TopicPartition).ToList();
                Logger.LogWarning("{Topic}: partitions lost {Partitions}", SubscribedTopic, Format(tps));
                OnPartitionsRemoved(c, tps);
            })
            .SetErrorHandler((_, error) =>
                Logger.LogWarning("Kafka consumer error {Code}: {Reason} (fatal={IsFatal})", error.Code, error.Reason, error.IsFatal))
            .Build();
    }

    private static string Format(IEnumerable<TopicPartition> partitions)
    {
        var list = partitions.Select(p => p.Partition.Value).Order().ToList();
        return list.Count == 0 ? "(none)" : "[" + string.Join(", ", list) + "]";
    }
}
