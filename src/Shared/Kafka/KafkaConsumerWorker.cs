using Confluent.Kafka;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using TransferMoney.Shared.Contracts;

namespace TransferMoney.Shared.Kafka;

/// <summary>
/// Consumes the <b>original</b> topic of one event type (group <c>&lt;service&gt;.&lt;topic&gt;</c>) and runs the
/// registered <see cref="IKafkaHandler{TEvent}"/> for each message, one at a time.
/// Registered together with its <see cref="KafkaRetryWorker{TEvent}"/> by
/// <see cref="KafkaServiceCollectionExtensions.AddKafkaConsumer{TEvent, THandler}"/>.
/// </summary>
/// <typeparam name="TEvent">The event type of the topic, e.g. <see cref="TransferRequested"/>.</typeparam>
/// <remarks>
/// <para>Delivery semantics: <b>at-least-once</b>. The offset is committed only after the handler returned (and so
/// after its DB transaction committed), or after a copy of the message was acknowledged by the broker on
/// <c>.retry</c>/<c>.dlq</c>. A crash before the commit means the message is read again; the inbox deduplicates.</para>
/// <para>Error policy (ADR 0004 section 4):</para>
/// <list type="number">
/// <item>Poison (<see cref="System.Text.Json.JsonException"/>, <see cref="UnknownEventTypeException"/>,
/// <see cref="PoisonMessageException"/>) → copy to <c>&lt;topic&gt;.dlq</c> (<c>x-retry-count = 0</c>), commit.</item>
/// <item>Any other exception → in-place retry: seek back + backoff (1 s, 2 s), up to
/// <see cref="KafkaRetryOptions.InPlaceAttempts"/> attempts in total.</item>
/// <item>Still failing → copy to <c>&lt;topic&gt;.retry</c> (<c>x-retry-count = 1</c>,
/// <c>x-retry-not-before = now + delay(1)</c>), commit. The partition moves on.</item>
/// <item>The copy could not be produced → no commit, seek back, counts as one more failed attempt.</item>
/// <item>Host shutting down → no commit, no copy.</item>
/// </list>
/// </remarks>
public class KafkaConsumerWorker<TEvent> : KafkaWorkerBase<TEvent>
    where TEvent : IntegrationEvent
{
    // Partitions whose current message failed: the offset being retried and how many attempts failed so far.
    // Only touched from the consume loop and from rebalance handlers, which librdkafka calls inside
    // Consume() on the same thread, so no locking is needed.
    private readonly Dictionary<TopicPartition, (Offset Offset, int FailedAttempts)> _failures = [];

    public KafkaConsumerWorker(
        KafkaConsumerRegistration registration,
        IServiceScopeFactory scopeFactory,
        IRawKafkaProducer producer,
        IOptions<KafkaOptions> options,
        ILoggerFactory loggerFactory)
        : base(registration, registration.Topic, registration.MainGroupId, scopeFactory, producer, options.Value,
            loggerFactory.CreateLogger($"{registration.HandlerType.FullName}.Consumer"))
    {
    }

    /// <inheritdoc />
    protected override ConsumeResult<string, byte[]> ConsumeNext(IConsumer<string, byte[]> consumer, CancellationToken ct) =>
        // Blocks until a message arrives or ct is cancelled.
        consumer.Consume(ct);

    /// <inheritdoc />
    protected override void OnPartitionsRemoved(IConsumer<string, byte[]> consumer, IReadOnlyList<TopicPartition> partitions)
    {
        foreach (var tp in partitions)
        {
            _failures.Remove(tp);
        }
    }

    /// <inheritdoc />
    protected override async Task ProcessAsync(IConsumer<string, byte[]> consumer, ConsumeResult<string, byte[]> result, CancellationToken ct)
    {
        TEvent evt;
        try
        {
            evt = Deserialize(result);
        }
        catch (Exception ex) when (IsPoison(ex))
        {
            // Retrying can never fix a payload that is not a valid event: straight to the DLQ.
            Logger.LogError(ex, "Undeserializable message on {Topic} [{Partition}] @ {Offset}, key={Key}: sending to {Dlq}",
                result.Topic, result.Partition.Value, result.Offset.Value, result.Message.Key, Registration.DlqTopic);
            await MoveAsync(consumer, result, Registration.DlqTopic, ex, retryCount: 0, notBefore: null, ct);
            return;
        }

        try
        {
            await InvokeHandlerAsync(evt, result, Registration.MainGroupId, retryRound: 0, ct);
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            // Shutting down mid-message: do not commit; whoever owns the partition next re-reads it.
            throw;
        }
        catch (Exception ex) when (IsHandlerPoison(ex))
        {
            Logger.LogError(ex, "Poison {EventType} {EventId} (correlationId {CorrelationId}): sending to {Dlq}",
                evt.EventType, evt.EventId, evt.CorrelationId, Registration.DlqTopic);
            await MoveAsync(consumer, result, Registration.DlqTopic, ex, retryCount: 0, notBefore: null, ct);
            return;
        }
        catch (Exception ex)
        {
            await HandleFailureAsync(consumer, result, evt, ex, ct);
            return;
        }

        _failures.Remove(result.TopicPartition);

        // Commit AFTER the handler succeeded (and so after its DB transaction committed).
        Commit(consumer, result);
    }

    private async Task HandleFailureAsync(
        IConsumer<string, byte[]> consumer, ConsumeResult<string, byte[]> result, TEvent evt, Exception ex, CancellationToken ct)
    {
        var failed = CountFailure(result);

        if (failed < RetryOptions.InPlaceAttempts)
        {
            // In-place retry: rewind and wait. While waiting, this consumer (all its partitions) pauses,
            // which is why there are only a few short attempts before the message moves to the retry topic.
            var delay = KafkaRetryOptions.GetInPlaceDelay(failed);
            Logger.LogWarning(ex,
                "Handler failed for {EventType} {EventId} (correlationId {CorrelationId}), attempt {Attempt}/{MaxAttempts}; retrying in {Delay}",
                evt.EventType, evt.EventId, evt.CorrelationId, failed, RetryOptions.InPlaceAttempts, delay);
            SeekBack(consumer, result);
            await Task.Delay(delay, ct);
            return;
        }

        var retryDelay = RetryOptions.GetRetryDelay(1);
        Logger.LogError(ex,
            "Handler failed for {EventType} {EventId} (correlationId {CorrelationId}) after {Attempts} attempts: moving to {RetryTopic} (round 1 in {Delay})",
            evt.EventType, evt.EventId, evt.CorrelationId, failed, Registration.RetryTopic, retryDelay);
        await MoveAsync(consumer, result, Registration.RetryTopic, ex, retryCount: 1, DateTimeOffset.UtcNow + retryDelay, ct);
    }

    /// <summary>
    /// Copies the message to <paramref name="target"/>, then commits the original offset. Order matters: commit only
    /// after the broker acknowledged the copy, otherwise a crash in between would lose the message.
    /// </summary>
    private async Task MoveAsync(
        IConsumer<string, byte[]> consumer, ConsumeResult<string, byte[]> result, string target, Exception ex,
        int retryCount, DateTimeOffset? notBefore, CancellationToken ct)
    {
        if (await TrySendCopyAsync(target, result, ex, retryCount, notBefore, ct))
        {
            _failures.Remove(result.TopicPartition);
            Commit(consumer, result);
            return;
        }

        // Copy failed (e.g. broker unreachable): keep the message, read it again after a backoff.
        var failed = CountFailure(result);
        SeekBack(consumer, result);
        await Task.Delay(KafkaRetryOptions.GetInPlaceDelay(failed), ct);
    }

    private int CountFailure(ConsumeResult<string, byte[]> result)
    {
        var failed = _failures.TryGetValue(result.TopicPartition, out var f) && f.Offset == result.Offset
            ? f.FailedAttempts + 1
            : 1;
        _failures[result.TopicPartition] = (result.Offset, failed);
        return failed;
    }
}
