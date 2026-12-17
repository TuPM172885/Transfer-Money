namespace TransferMoney.Shared.Kafka;

/// <summary>
/// Builds consumer group ids: one group per (service, topic), e.g. <c>account-service.transfer-requested</c>.
/// </summary>
/// <remarks>
/// <para>Why not one group per service? A rebalance stops every member of a group. If all consumers of a
/// service shared one group, a change in any of them (an instance starts, one consumer crashes) would
/// rebalance all of that service's topics at once. With one group per topic, a rebalance only touches the
/// consumers of that topic, and Kafka UI / <c>kafka-consumer-groups.sh --describe</c> shows the lag of each
/// topic separately.</para>
/// <para>Every instance of a service still uses the same name for a given topic, so the partitions of that
/// topic are split between the instances.</para>
/// </remarks>
public static class ConsumerGroupNames
{
    /// <summary>
    /// <c>{service}.{topic with '.' replaced by '-'}</c>, e.g. <c>For("transfer-service", "account.debited")</c>
    /// = <c>transfer-service.account-debited</c>. The dot is kept as the only separator between service and topic.
    /// </summary>
    public static string For(string service, string topic)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(service);
        ArgumentException.ThrowIfNullOrWhiteSpace(topic);
        return $"{service}.{topic.Replace('.', '-')}";
    }
}
