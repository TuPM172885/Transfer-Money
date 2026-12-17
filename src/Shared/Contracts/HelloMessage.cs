namespace TransferMoney.Shared.Contracts;

/// <summary>
/// Phase 1 "Hello Kafka" demo message on topic <see cref="Topics.DemoHello"/>.
/// Not a saga event, so it does not derive from <see cref="IntegrationEvent"/>.
/// </summary>
public sealed record HelloMessage(int Sequence, string Text, DateTimeOffset SentAt);
