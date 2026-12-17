using Confluent.Kafka;
using TransferMoney.Shared.Contracts;

namespace TransferMoney.Shared.Kafka;

/// <summary>
/// Business logic for one event type. The same handler runs for the original topic
/// (<see cref="KafkaConsumerWorker{TEvent}"/>) and for its retry topic (<see cref="KafkaRetryWorker{TEvent}"/>),
/// so it never needs to know where the message came from. Registered as <b>scoped</b>: one instance per message,
/// so a DbContext can be injected into its constructor.
/// </summary>
/// <typeparam name="TEvent">The event type of the topic, e.g. <see cref="TransferRequested"/>.</typeparam>
/// <remarks>
/// <para>Return normally → the offset is committed. Throw → the worker retries (in place, then via
/// <c>&lt;topic&gt;.retry</c>, finally <c>&lt;topic&gt;.dlq</c>). Throw <see cref="PoisonMessageException"/> when retrying
/// can never help: the message goes straight to the DLQ.</para>
/// <para>Idempotency: call <c>IInbox.TryMarkProcessedAsync(evt.EventId, context.ConsumerGroup, ct)</c> first, in the
/// same DB transaction as the business change. <see cref="KafkaMessageContext.ConsumerGroup"/> is always the group of
/// the <b>main</b> consumer, also on the retry topic (ADR 0004 section 5).</para>
/// </remarks>
public interface IKafkaHandler<in TEvent>
    where TEvent : IntegrationEvent
{
    Task HandleAsync(TEvent evt, KafkaMessageContext context, CancellationToken ct);
}

/// <summary>Where the message being handled comes from.</summary>
/// <param name="ConsumerGroup">Group id of the main consumer, e.g. <c>account-service.credit-requested</c>.
/// Use it for the inbox (<c>processed_messages</c>).</param>
/// <param name="Raw">The Kafka message as received: key, headers, topic (original or <c>.retry</c>), partition, offset.</param>
/// <param name="RetryRound">0 on the original topic, 1..n on the retry topic (<c>x-retry-count</c>).</param>
public sealed record KafkaMessageContext(string ConsumerGroup, ConsumeResult<string, byte[]> Raw, int RetryRound);

/// <summary>
/// Everything the two workers of one consumer (main + retry) need to know: which topic, which groups, which handler.
/// Created by <see cref="KafkaServiceCollectionExtensions.AddKafkaConsumer{TEvent, THandler}"/>.
/// </summary>
public sealed record KafkaConsumerRegistration
{
    public KafkaConsumerRegistration(string service, string topic, Type handlerType, AutoOffsetReset? autoOffsetReset = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(service);
        ArgumentException.ThrowIfNullOrWhiteSpace(topic);

        Service = service;
        Topic = topic;
        HandlerType = handlerType;
        AutoOffsetReset = autoOffsetReset;
        // RetryOf/DlqOf throw if the topic has no retry/DLQ topic: fail at startup, not at the first error.
        RetryTopic = Topics.RetryOf(topic);
        DlqTopic = Topics.DlqOf(topic);
        MainGroupId = ConsumerGroupNames.For(service, topic);
        RetryGroupId = ConsumerGroupNames.For(service, RetryTopic);
    }

    /// <summary>Service part of the group ids, e.g. <c>account-service</c>.</summary>
    public string Service { get; }

    /// <summary>Original topic, e.g. <c>account.credit-requested</c>.</summary>
    public string Topic { get; }

    /// <summary>Scoped class implementing <see cref="IKafkaHandler{TEvent}"/>.</summary>
    public Type HandlerType { get; }

    /// <summary><c>&lt;topic&gt;.retry</c>.</summary>
    public string RetryTopic { get; }

    /// <summary><c>&lt;topic&gt;.dlq</c>.</summary>
    public string DlqTopic { get; }

    /// <summary>Group of the main consumer, e.g. <c>account-service.account-credit-requested</c>. Also the inbox name.</summary>
    public string MainGroupId { get; }

    /// <summary>
    /// Where both workers start when their group has no committed offset yet. null = the project default
    /// (<see cref="Confluent.Kafka.AutoOffsetReset.Earliest"/>, see <see cref="KafkaConfigFactory.CreateConsumerConfig"/>).
    /// </summary>
    public AutoOffsetReset? AutoOffsetReset { get; }

    /// <summary>Group of the retry consumer, e.g. <c>account-service.account-credit-requested-retry</c>.</summary>
    public string RetryGroupId { get; }
}
