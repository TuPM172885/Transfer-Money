using TransferMoney.Shared.Kafka;

namespace TransferMoney.AccountService.Consumers;

/// <summary>Consumer group ids of Account Service.</summary>
public static class ConsumerGroups
{
    /// <summary>Service part of every group id.</summary>
    public const string Service = "account-service";

    /// <summary>
    /// One group per topic (see <see cref="ConsumerGroupNames"/>): <c>account-service.transfer-requested</c>,
    /// <c>account-service.credit-requested</c>, ... A rebalance of one topic's group (e.g. its consumer crashed)
    /// does not stop the consumers of the other topics. All instances of Account Service use the same name per
    /// topic, so each topic's partitions are split between them.
    /// </summary>
    public static string For(string topic) => ConsumerGroupNames.For(Service, topic);
}
