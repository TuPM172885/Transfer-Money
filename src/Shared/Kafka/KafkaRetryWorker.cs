using Confluent.Kafka;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using TransferMoney.Shared.Contracts;

namespace TransferMoney.Shared.Kafka;

/// <summary>
/// Consumes <c>&lt;topic&gt;.retry</c> (group <c>&lt;service&gt;.&lt;topic&gt;-retry</c>) and runs the <b>same</b>
/// <see cref="IKafkaHandler{TEvent}"/> as the main <see cref="KafkaConsumerWorker{TEvent}"/>, once per retry round.
/// </summary>
/// <typeparam name="TEvent">The event type of the original topic.</typeparam>
/// <remarks>
/// <para>Policy (ADR 0004 section 4, "on the retry topic"):</para>
/// <list type="number">
/// <item>Too early (<c>now &lt; x-retry-not-before</c>) → <c>Pause</c> the partition, <c>Seek</c> back to the message
/// and <c>Resume</c> when it is due. Meanwhile <c>Consume()</c> keeps being called with a short timeout (it returns
/// nothing for a paused partition), so the consumer stays a live group member and still sees rebalances.
/// No busy loop, no long <c>Task.Delay</c>.</item>
/// <item>Due → handler once (no in-place retries). Success → commit.</item>
/// <item>Failure in round n &lt; <see cref="KafkaRetryOptions.RetryRounds"/> → copy to <c>.retry</c> with round n + 1 and
/// the next delay, commit. Failure in the last round → <c>.dlq</c> with <c>x-retry-count = n</c>, commit.
/// Poison → <c>.dlq</c> right away.</item>
/// </list>
/// <para>The inbox is written under the <b>main</b> consumer's group (<c>x-consumer-group</c>), never under this
/// worker's <c>-retry</c> group: then a message that was already processed on the original topic and slipped into the
/// retry topic as a duplicate copy is recognised as a duplicate (ADR 0004 section 5).</para>
/// </remarks>
public class KafkaRetryWorker<TEvent> : KafkaWorkerBase<TEvent>
    where TEvent : IntegrationEvent
{
    /// <summary>
    /// Longest wait inside one Consume() call. Short, so due partitions are resumed on time and the loop
    /// notices shutdown quickly; far below max.poll.interval.ms (5 min), so the consumer never looks dead.
    /// </summary>
    private static readonly TimeSpan MaxPollTimeout = TimeSpan.FromMilliseconds(500);

    /// <summary>Backoff after a copy to .retry/.dlq could not be produced.</summary>
    private static readonly TimeSpan ProduceFailureBackoff = TimeSpan.FromSeconds(5);

    // Paused partitions and when to resume them. Touched only from the consume loop and the rebalance handlers
    // (which run inside Consume() on the same thread).
    private readonly Dictionary<TopicPartition, DateTimeOffset> _pausedUntil = [];

    public KafkaRetryWorker(
        KafkaConsumerRegistration registration,
        IServiceScopeFactory scopeFactory,
        IRawKafkaProducer producer,
        IOptions<KafkaOptions> options,
        ILoggerFactory loggerFactory)
        : base(registration, registration.RetryTopic, registration.RetryGroupId, scopeFactory, producer, options.Value,
            loggerFactory.CreateLogger($"{registration.HandlerType.FullName}.Retry"))
    {
    }

    /// <inheritdoc />
    protected override ConsumeResult<string, byte[]>? ConsumeNext(IConsumer<string, byte[]> consumer, CancellationToken ct)
    {
        ct.ThrowIfCancellationRequested();
        var now = DateTimeOffset.UtcNow;

        ResumeDuePartitions(consumer, now);

        var timeout = MaxPollTimeout;
        if (_pausedUntil.Count > 0)
        {
            var untilNext = _pausedUntil.Values.Min() - now;
            if (untilNext < timeout)
            {
                timeout = untilNext > TimeSpan.Zero ? untilNext : TimeSpan.FromMilliseconds(1);
            }
        }

        // Returns null after the timeout when nothing is available (e.g. every partition is paused).
        return consumer.Consume(timeout);
    }

    /// <inheritdoc />
    protected override void OnPartitionsAssigned(IConsumer<string, byte[]> consumer, IReadOnlyList<TopicPartition> partitions)
    {
        // Defensive: with the cooperative-sticky assignor the client keeps the app-level "paused" flag of a partition
        // across revoke -> re-assign. We forgot our _pausedUntil entry, so nobody would ever resume it and retries
        // would silently stop. Resume is harmless for partitions that are not paused.
        TryResume(consumer, partitions);
    }

    /// <inheritdoc />
    protected override void OnPartitionsRemoved(IConsumer<string, byte[]> consumer, IReadOnlyList<TopicPartition> partitions)
    {
        // Not ours any more. The next owner reads from the committed offset and pauses on its own if needed.
        // Also clear the client-side pause flag of partitions we had paused (see OnPartitionsAssigned).
        var wasPaused = partitions.Where(_pausedUntil.ContainsKey).ToList();
        foreach (var tp in partitions)
        {
            _pausedUntil.Remove(tp);
        }

        TryResume(consumer, wasPaused);
    }

    private void TryResume(IConsumer<string, byte[]> consumer, IReadOnlyCollection<TopicPartition> partitions)
    {
        if (partitions.Count == 0)
        {
            return;
        }

        try
        {
            consumer.Resume(partitions);
        }
        catch (KafkaException ex) when (IsNotPausedOrUnknown(ex))
        {
            // Expected on a fresh assignment: the partition is not known/paused yet, so there is nothing to resume.
            Logger.LogDebug("Nothing to resume for {Partitions}: {Reason}", string.Join(", ", partitions), ex.Error.Reason);
        }
        catch (KafkaException ex)
        {
            Logger.LogWarning("Could not resume {Partitions}: {Reason}", string.Join(", ", partitions),
                ex is TopicPartitionException tpe ? string.Join("; ", tpe.Results.Select(r => $"{r.TopicPartition}: {r.Error.Code} {r.Error.Reason}")) : ex.Error.Reason);
        }
    }

    private static bool IsNotPausedOrUnknown(KafkaException ex) =>
        ex is TopicPartitionException tpe && tpe.Results.Count > 0
            // Resume reports per-partition errors; the top-level reason is a generic "An error occurred ...".
            ? tpe.Results.All(r => !r.Error.IsError || IsNotPausedOrUnknown(r.Error))
            : IsNotPausedOrUnknown(ex.Error);

    private static bool IsNotPausedOrUnknown(Error error) =>
        error.Code is ErrorCode.Local_UnknownPartition or ErrorCode.Local_State or ErrorCode.Local_InvalidArg
        || error.Reason.Contains("not paused", StringComparison.OrdinalIgnoreCase)
        || error.Reason.Contains("unknown", StringComparison.OrdinalIgnoreCase);

    /// <inheritdoc />
    protected override async Task ProcessAsync(IConsumer<string, byte[]> consumer, ConsumeResult<string, byte[]> result, CancellationToken ct)
    {
        // 1. Owner filter FIRST, before the not-before wait: a foreign copy must never pause our partition.
        // Kafka lesson: <topic>.retry is shared by every consumer group that consumes <topic> (e.g. account.debited is
        // read by transfer-service and notification-service). Each group's retry worker therefore sees EVERY copy,
        // including copies produced by another group's failures. Filter by owner (x-consumer-group): skip and commit
        // what is not ours; the owner's own retry worker reads it with its own group. Alternative design: one retry
        // topic per group (<group>.<topic>.retry), which needs no filtering but multiplies topics.
        var ownerGroup = ReadStringHeader(result, MessageHeaders.ConsumerGroup);
        if (ownerGroup is not null && ownerGroup != Registration.MainGroupId)
        {
            Logger.LogDebug("Copy at {TopicPartitionOffset} belongs to another consumer group ({Owner}); skipping",
                result.TopicPartitionOffset, ownerGroup);
            Commit(consumer, result);
            return;
        }

        // 2. Not due yet: park the partition instead of sleeping. A missing/unparsable header means "process now".
        if (ReadLongHeader(result, MessageHeaders.RetryNotBefore) is { } notBeforeMs)
        {
            var notBefore = DateTimeOffset.FromUnixTimeMilliseconds(notBeforeMs);
            if (DateTimeOffset.UtcNow < notBefore)
            {
                PauseUntil(consumer, result, notBefore);
                return;
            }
        }

        if (ownerGroup is null)
        {
            Logger.LogWarning("Copy at {TopicPartitionOffset} has no {Header} header; treating it as ours ({Group})",
                result.TopicPartitionOffset, MessageHeaders.ConsumerGroup, Registration.MainGroupId);
        }

        var round = (int)Math.Clamp(ReadLongHeader(result, MessageHeaders.RetryCount) ?? 1, 1, int.MaxValue);
        // The main consumer's group: the inbox must see the same name as on the original topic.
        var inboxGroup = Registration.MainGroupId;

        TEvent evt;
        try
        {
            evt = Deserialize(result);
        }
        catch (Exception ex) when (IsPoison(ex))
        {
            Logger.LogError(ex, "Undeserializable message on {Topic} @ {Offset}: sending to {Dlq}", result.Topic, result.Offset.Value, Registration.DlqTopic);
            await MoveAsync(consumer, result, Registration.DlqTopic, ex, round, notBefore: null, ct);
            return;
        }

        // 3. Due: run the handler exactly once.
        try
        {
            await InvokeHandlerAsync(evt, result, inboxGroup, round, ct);
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            throw; // shutting down: no commit, no copy
        }
        catch (Exception ex) when (IsHandlerPoison(ex))
        {
            Logger.LogError(ex, "Poison {EventType} {EventId} in retry round {Round}: sending to {Dlq}",
                evt.EventType, evt.EventId, round, Registration.DlqTopic);
            await MoveAsync(consumer, result, Registration.DlqTopic, ex, round, notBefore: null, ct);
            return;
        }
        catch (Exception ex)
        {
            if (round < RetryOptions.RetryRounds)
            {
                var next = round + 1;
                var delay = RetryOptions.GetRetryDelay(next);
                Logger.LogWarning(ex, "Retry round {Round}/{Rounds} failed for {EventType} {EventId} (correlationId {CorrelationId}); round {Next} in {Delay}",
                    round, RetryOptions.RetryRounds, evt.EventType, evt.EventId, evt.CorrelationId, next, delay);
                await MoveAsync(consumer, result, Registration.RetryTopic, ex, next, DateTimeOffset.UtcNow + delay, ct);
            }
            else
            {
                Logger.LogError(ex, "Last retry round {Round} failed for {EventType} {EventId} (correlationId {CorrelationId}): sending to {Dlq}",
                    round, evt.EventType, evt.EventId, evt.CorrelationId, Registration.DlqTopic);
                await MoveAsync(consumer, result, Registration.DlqTopic, ex, round, notBefore: null, ct);
            }

            return;
        }

        // 4. Success.
        Logger.LogInformation("{EventType} {EventId} succeeded in retry round {Round}", evt.EventType, evt.EventId, round);
        Commit(consumer, result);
    }

    /// <summary>Copies the message to <paramref name="target"/> and commits only after the broker acked the copy.</summary>
    private async Task MoveAsync(
        IConsumer<string, byte[]> consumer, ConsumeResult<string, byte[]> result, string target, Exception ex,
        int retryCount, DateTimeOffset? notBefore, CancellationToken ct)
    {
        if (await TrySendCopyAsync(target, result, ex, retryCount, notBefore, ct))
        {
            Commit(consumer, result);
            return;
        }

        // Not committed: read the same message again later (it is a failed attempt; the handler runs again then).
        PauseUntil(consumer, result, DateTimeOffset.UtcNow + ProduceFailureBackoff);
    }

    private void PauseUntil(IConsumer<string, byte[]> consumer, ConsumeResult<string, byte[]> result, DateTimeOffset until)
    {
        try
        {
            // Pause: Consume() stops returning messages of this partition (other partitions, if any, go on).
            // Seek: the message we just read must be returned again after Resume.
            consumer.Pause([result.TopicPartition]);
            consumer.Seek(result.TopicPartitionOffset);
            _pausedUntil[result.TopicPartition] = until;
            Logger.LogDebug("Paused {TopicPartition} until {Until:O}", result.TopicPartition, until);
        }
        catch (KafkaException ex)
        {
            // Partition revoked in the meantime: the new owner starts from the committed offset (before this message).
            Logger.LogWarning("Could not pause {TopicPartitionOffset}: {Reason}", result.TopicPartitionOffset, ex.Error.Reason);
        }
    }

    private void ResumeDuePartitions(IConsumer<string, byte[]> consumer, DateTimeOffset now)
    {
        if (_pausedUntil.Count == 0)
        {
            return;
        }

        var due = _pausedUntil.Where(p => p.Value <= now).Select(p => p.Key).ToList();
        if (due.Count == 0)
        {
            return;
        }

        foreach (var tp in due)
        {
            _pausedUntil.Remove(tp);
        }

        try
        {
            consumer.Resume(due);
        }
        catch (KafkaException ex)
        {
            Logger.LogWarning("Could not resume {Partitions}: {Reason}", string.Join(", ", due), ex.Error.Reason);
        }
    }
}
