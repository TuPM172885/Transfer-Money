using System.Text.Json;
using Confluent.Kafka;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using TransferMoney.Shared.Contracts;

namespace TransferMoney.Shared.Kafka;

/// <summary>
/// Base class for a background service that consumes one topic carrying one event type
/// (ADR 0001: one event type per topic) and processes messages one at a time.
/// </summary>
/// <typeparam name="TEvent">The event type of the topic, e.g. <see cref="TransferRequested"/>.</typeparam>
/// <remarks>
/// <para>Delivery semantics: <b>at-least-once</b>. The offset is committed only after
/// <see cref="HandleAsync"/> returned successfully, so a crash before the commit means the message is read
/// again. Handlers must therefore be idempotent: mark the <c>eventId</c> in <c>processed_messages</c> with
/// <c>IInbox.TryMarkProcessedAsync(evt.EventId, GroupId, ...)</c> in the same DB transaction as the business change.</para>
/// <para>What happens to a message:</para>
/// <list type="bullet">
/// <item>Handler succeeds → offset committed.</item>
/// <item>Handler throws → not committed; the consumer seeks back to the same offset and retries after a
/// backoff (1 s, 2 s, then 5 s), forever. Phase 4 replaces this with a retry topic and a DLQ.</item>
/// <item>Payload cannot be deserialized (<see cref="JsonException"/> / <see cref="UnknownEventTypeException"/>)
/// → poison message: logged at Error and committed (skipped). Phase 4: send to the DLQ instead.</item>
/// </list>
/// <para>Example:</para>
/// <code>
/// public sealed class TransferRequestedConsumer(
///     IServiceScopeFactory scopeFactory, IOptions&lt;KafkaOptions&gt; options, ILogger&lt;TransferRequestedConsumer&gt; logger)
///     : KafkaConsumerWorker&lt;TransferRequested&gt;(Topics.TransferRequested,
///         ConsumerGroupNames.For("account-service", Topics.TransferRequested), scopeFactory, options.Value, logger)
/// {
///     protected override async Task HandleAsync(TransferRequested evt, ConsumeResult&lt;string, byte[]&gt; raw,
///         IServiceProvider services, CancellationToken ct)
///     {
///         var db = services.GetRequiredService&lt;AccountDbContext&gt;(); // scoped: one per message
///         ...
///     }
/// }
/// // Program.cs
/// builder.Services.AddKafkaConsumer&lt;TransferRequestedConsumer&gt;();
/// </code>
/// </remarks>
public abstract class KafkaConsumerWorker<TEvent> : BackgroundService
    where TEvent : IntegrationEvent
{
    private readonly string _topic;
    private readonly string _groupId;
    private readonly IServiceScopeFactory _scopeFactory;
    private readonly KafkaOptions _options;

    // Partitions whose current message failed: the offset being retried and how many attempts so far.
    // Only touched from the consume loop and from rebalance handlers, which librdkafka calls inside
    // Consume() on the same thread, so no locking is needed.
    private readonly Dictionary<TopicPartition, (Offset Offset, int Attempts)> _failures = [];

    /// <param name="topic">Topic to subscribe to. Use a constant from <see cref="Topics"/>.</param>
    /// <param name="groupId">Consumer group id, usually from <see cref="ConsumerGroupNames.For"/> (one group per
    /// service and topic). Every instance of a service uses the same id so the partitions are split between
    /// them; a different id gets its own copy of every message.</param>
    /// <param name="scopeFactory">Used to create one DI scope per message (scoped DbContext etc.).</param>
    /// <param name="options">Kafka connection settings (usually <c>IOptions&lt;KafkaOptions&gt;.Value</c>).</param>
    /// <param name="logger">Logger of the derived class.</param>
    protected KafkaConsumerWorker(
        string topic,
        string groupId,
        IServiceScopeFactory scopeFactory,
        KafkaOptions options,
        ILogger logger)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(topic);
        ArgumentException.ThrowIfNullOrWhiteSpace(groupId);

        _topic = topic;
        _groupId = groupId;
        _scopeFactory = scopeFactory;
        _options = options;
        Logger = logger;
    }

    /// <summary>
    /// Consumer group id of this worker. Handlers pass it to <c>IInbox.TryMarkProcessedAsync</c>: deduplication
    /// is per group, because two groups reading the same topic must each process every message once.
    /// </summary>
    protected string GroupId => _groupId;

    /// <summary>Logger passed to the constructor, available to derived classes.</summary>
    protected ILogger Logger { get; }

    /// <summary>
    /// Processes one message. Return normally to have its offset committed; throw to have it retried.
    /// </summary>
    /// <param name="evt">The deserialized event.</param>
    /// <param name="raw">The Kafka message as received: key, headers, topic, partition, offset.</param>
    /// <param name="services">Service provider of a DI scope created for this message only
    /// (resolve the DbContext here; it is disposed after the handler returns).</param>
    /// <param name="ct">Signalled when the host is shutting down.</param>
    protected abstract Task HandleAsync(
        TEvent evt,
        ConsumeResult<string, byte[]> raw,
        IServiceProvider services,
        CancellationToken ct);

    /// <summary>Wait before retry number <paramref name="attempt"/> (1-based): 1 s, 2 s, then 5 s.</summary>
    protected virtual TimeSpan GetRetryDelay(int attempt) => attempt switch
    {
        1 => TimeSpan.FromSeconds(1),
        2 => TimeSpan.FromSeconds(2),
        _ => TimeSpan.FromSeconds(5),
    };

    /// <inheritdoc />
    protected override Task ExecuteAsync(CancellationToken stoppingToken) =>
        // Consume() is a blocking call, so the loop must not run on the thread that starts the host,
        // otherwise app startup (and every other hosted service) would wait for the first message.
        // Task.Run puts it on a thread-pool thread; one blocked thread per consumer is fine here.
        Task.Run(() => ConsumeLoopAsync(stoppingToken), stoppingToken);

    private async Task ConsumeLoopAsync(CancellationToken ct)
    {
        using var consumer = BuildConsumer();
        consumer.Subscribe(_topic);
        Logger.LogInformation("Consuming {Topic} as group {GroupId}", _topic, _groupId);

        try
        {
            while (!ct.IsCancellationRequested)
            {
                ConsumeResult<string, byte[]> result;
                try
                {
                    // Blocks until a message arrives or ct is cancelled. Also where rebalance callbacks run.
                    result = consumer.Consume(ct);
                }
                catch (ConsumeException ex) when (!ex.Error.IsFatal)
                {
                    // E.g. UnknownTopicOrPart when the topic was not created yet. The consumer is still
                    // usable, so wait a moment and keep going.
                    Logger.LogWarning("Consume error on {Topic}: {Code} {Reason}", _topic, ex.Error.Code, ex.Error.Reason);
                    await Task.Delay(TimeSpan.FromSeconds(1), ct);
                    continue;
                }

                await ProcessAsync(consumer, result, ct);
            }
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            // Host is stopping: fall through to Close().
        }
        catch (ConsumeException ex)
        {
            // Only fatal errors reach this point: this consumer instance is unusable. Rethrowing lets
            // the host stop (default BackgroundServiceExceptionBehavior.StopHost) instead of keeping a
            // service alive that silently consumes nothing.
            Logger.LogCritical(ex, "Fatal consume error on {Topic}: {Code} {Reason}", _topic, ex.Error.Code, ex.Error.Reason);
            throw;
        }
        finally
        {
            // Close() leaves the group right away, so the other instances get our partitions now
            // instead of after the session timeout (~45 s). Uncommitted messages are re-read by them.
            Logger.LogInformation("Closing consumer for {Topic} (leaving group {GroupId})", _topic, _groupId);
            try
            {
                consumer.Close();
            }
            catch (Exception closeEx)
            {
                // Never let a failing Close() replace the exception that got us here (e.g. a fatal error).
                Logger.LogWarning(closeEx, "Error while closing consumer for {Topic}", _topic);
            }
        }
    }

    private async Task ProcessAsync(IConsumer<string, byte[]> consumer, ConsumeResult<string, byte[]> result, CancellationToken ct)
    {
        // Every log line written while handling this message (also inside HandleAsync) carries these properties.
        using var logScope = Logger.BeginScope("{Topic} [{Partition}] @ {Offset}",
            result.Topic, result.Partition.Value, result.Offset.Value);

        TEvent evt;
        try
        {
            // A null value (tombstone) becomes an empty payload and fails here as well.
            evt = EventSerializer.Deserialize<TEvent>(result.Message.Value);
        }
        catch (Exception ex) when (ex is JsonException or UnknownEventTypeException)
        {
            // Poison message: retrying can never succeed, and not committing would block the partition
            // forever. Skip it by committing.
            // TODO phase 4: send to DLQ (copy the raw bytes + x-original-topic / x-error headers) before committing.
            Logger.LogError(ex, "Skipping undeserializable message on {Topic} [{Partition}] @ {Offset}, key={Key}",
                result.Topic, result.Partition.Value, result.Offset.Value, result.Message.Key);
            Commit(consumer, result);
            return;
        }

        try
        {
            // One DI scope per message: a fresh DbContext (no state leaking between messages),
            // disposed as soon as the message is done.
            await using (var scope = _scopeFactory.CreateAsyncScope())
            {
                await HandleAsync(evt, result, scope.ServiceProvider, ct);
            }
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            // Shutting down mid-message: do not commit; whoever owns the partition next re-reads it.
            throw;
        }
        catch (Exception ex)
        {
            await RetryLaterAsync(consumer, result, evt, ex, ct);
            return;
        }

        _failures.Remove(result.TopicPartition);

        // Commit AFTER the handler succeeded (and so after its DB transaction committed).
        Commit(consumer, result);
    }

    private async Task RetryLaterAsync(
        IConsumer<string, byte[]> consumer, ConsumeResult<string, byte[]> result, TEvent evt, Exception ex, CancellationToken ct)
    {
        var attempts = _failures.TryGetValue(result.TopicPartition, out var f) && f.Offset == result.Offset
            ? f.Attempts + 1
            : 1;
        _failures[result.TopicPartition] = (result.Offset, attempts);

        var delay = GetRetryDelay(attempts);

        // Retries are endless (until phase 4), so log the full exception only on the first attempt and every
        // 10th one; in between a one-line warning is enough and keeps the log readable.
        if (attempts == 1 || attempts % 10 == 0)
        {
            Logger.LogError(ex,
                "Handler failed for {EventType} {EventId} (correlationId {CorrelationId}) on {Topic} [{Partition}] @ {Offset}, attempt {Attempt}; " +
                "retrying in {Delay}. The whole consumer (all its partitions of this topic) is paused until this message succeeds",
                evt.EventType, evt.EventId, evt.CorrelationId, result.Topic, result.Partition.Value, result.Offset.Value, attempts, delay);
        }
        else
        {
            Logger.LogWarning(
                "Handler failed again for {EventType} {EventId} on {Topic} [{Partition}] @ {Offset}, attempt {Attempt}: {Error}; " +
                "retrying in {Delay}, consumer (all its partitions) still paused",
                evt.EventType, evt.EventId, result.Topic, result.Partition.Value, result.Offset.Value, attempts, ex.Message, delay);
        }

        try
        {
            // Rewind this partition so the next Consume() returns the same message again.
            // Seek (instead of retrying in a loop right here) keeps calling Consume(), so the consumer
            // stays a live group member (max.poll.interval.ms) and rebalances are still handled.
            consumer.Seek(result.TopicPartitionOffset);
        }
        catch (KafkaException seekEx)
        {
            // The partition was revoked in the meantime; its new owner starts from the last committed
            // offset, which is still before this message, so nothing is lost.
            Logger.LogWarning("Could not seek back {TopicPartitionOffset}: {Reason}", result.TopicPartitionOffset, seekEx.Error.Reason);
        }

        // Blocking retry: while waiting, the whole consumer (all its partitions) pauses.
        // TODO phase 4: publish to a retry topic / DLQ instead, so one bad message does not block the partition.
        await Task.Delay(delay, ct);
    }

    private void Commit(IConsumer<string, byte[]> consumer, ConsumeResult<string, byte[]> result)
    {
        try
        {
            // Stores offset + 1 for this partition in the group: "next message I want to read".
            consumer.Commit(result);
        }
        catch (KafkaException ex)
        {
            // Typically a rebalance took the partition away before the commit. The new owner re-reads
            // the message (at-least-once): a duplicate, which the idempotent handler must tolerate.
            Logger.LogWarning("Commit failed for {TopicPartitionOffset}: {Reason}", result.TopicPartitionOffset, ex.Error.Reason);
        }
    }

    private IConsumer<string, byte[]> BuildConsumer() =>
        // Shared defaults: EnableAutoCommit = false, AutoOffsetReset = Earliest (see KafkaConfigFactory).
        new ConsumerBuilder<string, byte[]>(_options.CreateConsumerConfig(_groupId))
            // Partitions given to this instance (at start and after every rebalance).
            .SetPartitionsAssignedHandler((_, partitions) =>
                Logger.LogInformation("{Topic}: partitions assigned {Partitions}", _topic, Format(partitions)))
            // Partitions taken away cleanly (another instance joined/left, or we are closing).
            // We commit after every message, so there is nothing pending to commit here.
            .SetPartitionsRevokedHandler((_, partitions) =>
            {
                Logger.LogInformation("{Topic}: partitions revoked {Partitions}", _topic, Format(partitions.Select(p => p.TopicPartition)));
                ForgetFailures(partitions.Select(p => p.TopicPartition));
            })
            // Partitions lost without a clean revoke (e.g. session timeout): another instance may
            // already be processing them.
            .SetPartitionsLostHandler((_, partitions) =>
            {
                Logger.LogWarning("{Topic}: partitions lost {Partitions}", _topic, Format(partitions.Select(p => p.TopicPartition)));
                ForgetFailures(partitions.Select(p => p.TopicPartition));
            })
            .SetErrorHandler((_, error) =>
                Logger.LogWarning("Kafka consumer error {Code}: {Reason} (fatal={IsFatal})", error.Code, error.Reason, error.IsFatal))
            .Build();

    private void ForgetFailures(IEnumerable<TopicPartition> partitions)
    {
        foreach (var tp in partitions)
        {
            _failures.Remove(tp);
        }
    }

    private static string Format(IEnumerable<TopicPartition> partitions)
    {
        var list = partitions.Select(p => p.Partition.Value).Order().ToList();
        return list.Count == 0 ? "(none)" : "[" + string.Join(", ", list) + "]";
    }
}
