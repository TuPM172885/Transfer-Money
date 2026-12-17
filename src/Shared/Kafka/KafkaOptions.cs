namespace TransferMoney.Shared.Kafka;

/// <summary>
/// Kafka connection settings, bound from the "Kafka" section of configuration:
/// <code>
/// "Kafka": { "BootstrapServers": "localhost:9092", "ClientId": "transfer-service", "GroupId": "transfer-service" }
/// </code>
/// Override from the shell with environment variables, e.g. <c>Kafka__BootstrapServers=localhost:9092</c>.
/// </summary>
public sealed class KafkaOptions
{
    public const string SectionName = "Kafka";

    /// <summary>
    /// Initial broker address(es), comma separated. The client only needs one to start:
    /// it asks that broker for the full cluster metadata (all brokers, topics, partition leaders).
    /// </summary>
    public string BootstrapServers { get; set; } = "localhost:9092";

    /// <summary>
    /// Logical name of this application. Shows up in broker logs, quotas and Kafka UI,
    /// which makes it easier to see who is producing or consuming.
    /// </summary>
    public string ClientId { get; set; } = "transfer-money";

    /// <summary>
    /// Consumer group id. All consumers with the same group id share the partitions of a topic
    /// (each partition is read by exactly one member) and share committed offsets.
    /// Not needed by producer-only apps.
    /// </summary>
    public string? GroupId { get; set; }

    /// <summary>
    /// Retry / dead-letter policy of the consumer workers (section <c>Kafka:Retry</c>, ADR 0004).
    /// </summary>
    public KafkaRetryOptions Retry { get; set; } = new();
}
