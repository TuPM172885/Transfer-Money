using Confluent.Kafka;
using Microsoft.Extensions.Options;
using TransferMoney.Shared.Contracts;
using TransferMoney.Shared.Kafka;
using TransferMoney.TransferService.Saga;

namespace TransferMoney.TransferService.Consumers;

/// <summary>
/// Base for the five consumers of Account Service result topics. Each topic gets its own consumer (one event
/// type per topic, ADR 0001) in its own consumer group, e.g. "transfer-service.account-debited"
/// (<see cref="ConsumerGroupNames"/>): run two TransferService instances and Kafka splits the partitions of
/// every topic between them, and a rebalance of one topic's group does not pause the other four.
/// </summary>
/// <remarks>
/// The logic lives in <see cref="TransferEventHandler"/>; these classes only bind a topic to it.
/// Offsets are committed by <see cref="KafkaConsumerWorker{TEvent}"/> after the handler returns, i.e. after
/// the handler's DB transaction (inbox mark + status UPDATE + outbox) committed (at-least-once delivery,
/// deduplicated by processed_messages). A no-op (late or duplicate event) also returns normally and is
/// committed; only real errors (DB down, ...) throw and are retried.
/// </remarks>
public abstract class AccountResultConsumer<TEvent>(
    string topic,
    IServiceScopeFactory scopeFactory,
    IOptions<KafkaOptions> options,
    ILogger logger)
    : KafkaConsumerWorker<TEvent>(topic, ConsumerGroupNames.For(ServiceName, topic), scopeFactory, options.Value, logger)
    where TEvent : IntegrationEvent
{
    /// <summary>
    /// Service part of the group ids. Shared by every instance of Transfer Service so they split partitions
    /// instead of all reading everything.
    /// </summary>
    public const string ServiceName = "transfer-service";

    protected override Task HandleAsync(TEvent evt, ConsumeResult<string, byte[]> raw, IServiceProvider services, CancellationToken ct) =>
        services.GetRequiredService<TransferEventHandler>().HandleAsync(evt, GroupId, ct);
}

public sealed class AccountDebitedConsumer(IServiceScopeFactory scopeFactory, IOptions<KafkaOptions> options, ILogger<AccountDebitedConsumer> logger)
    : AccountResultConsumer<AccountDebited>(Topics.AccountDebited, scopeFactory, options, logger);

public sealed class AccountDebitFailedConsumer(IServiceScopeFactory scopeFactory, IOptions<KafkaOptions> options, ILogger<AccountDebitFailedConsumer> logger)
    : AccountResultConsumer<AccountDebitFailed>(Topics.AccountDebitFailed, scopeFactory, options, logger);

public sealed class AccountCreditedConsumer(IServiceScopeFactory scopeFactory, IOptions<KafkaOptions> options, ILogger<AccountCreditedConsumer> logger)
    : AccountResultConsumer<AccountCredited>(Topics.AccountCredited, scopeFactory, options, logger);

public sealed class AccountCreditFailedConsumer(IServiceScopeFactory scopeFactory, IOptions<KafkaOptions> options, ILogger<AccountCreditFailedConsumer> logger)
    : AccountResultConsumer<AccountCreditFailed>(Topics.AccountCreditFailed, scopeFactory, options, logger);

public sealed class AccountRefundedConsumer(IServiceScopeFactory scopeFactory, IOptions<KafkaOptions> options, ILogger<AccountRefundedConsumer> logger)
    : AccountResultConsumer<AccountRefunded>(Topics.AccountRefunded, scopeFactory, options, logger);
