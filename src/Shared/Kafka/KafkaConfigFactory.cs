using Confluent.Kafka;

namespace TransferMoney.Shared.Kafka;

/// <summary>
/// Builds Confluent.Kafka configs with the project-wide defaults (see CLAUDE.md).
/// Every producer and consumer in the repo should start from these so the
/// reliability settings are the same everywhere.
/// </summary>
public static class KafkaConfigFactory
{
    /// <summary>Producer config: idempotent, waits for all in-sync replicas.</summary>
    public static ProducerConfig CreateProducerConfig(this KafkaOptions options) => new()
    {
        BootstrapServers = options.BootstrapServers,
        ClientId = options.ClientId,

        // Acks=All: the broker confirms a write only after every in-sync replica has it.
        // Slower than Acks=Leader, but an acknowledged message survives a broker crash.
        Acks = Acks.All,

        // Idempotence: the producer numbers its messages so the broker can drop duplicates
        // created by internal retries (e.g. the ack got lost and the client resent).
        // It also keeps per-partition order during retries. Requires Acks=All.
        EnableIdempotence = true,

        // How a key is mapped to a partition: murmur2(key) % partitionCount.
        // librdkafka (and so Confluent.Kafka) defaults to consistent_random (CRC32), but the Java
        // client, Kafka Streams and Kafka UI use murmur2. With different hashes the same key could
        // land on different partitions depending on which client produced it, breaking per-key order.
        // Murmur2Random = murmur2 for keyed messages, random partition for messages without a key.
        Partitioner = Partitioner.Murmur2Random,
    };

    /// <summary>
    /// Consumer config: manual commit, start from the beginning when the group has no offset yet.
    /// </summary>
    /// <param name="options">Connection settings.</param>
    /// <param name="groupId">Overrides <see cref="KafkaOptions.GroupId"/> (e.g. from a CLI argument).</param>
    public static ConsumerConfig CreateConsumerConfig(this KafkaOptions options, string? groupId = null)
    {
        var group = groupId ?? options.GroupId;
        if (string.IsNullOrWhiteSpace(group))
        {
            throw new InvalidOperationException(
                $"A consumer needs a group id: set '{KafkaOptions.SectionName}:GroupId' or pass one explicitly.");
        }

        return new ConsumerConfig
        {
            BootstrapServers = options.BootstrapServers,
            ClientId = options.ClientId,
            GroupId = group,

            // We call Commit() ourselves, only after a message is fully processed.
            // With auto-commit the client commits in the background every few seconds,
            // so a crash could "lose" a message that was committed but not yet processed.
            EnableAutoCommit = false,

            // Where to start when this group has never committed an offset for a partition.
            // Earliest = read the topic from the start; Latest would skip existing messages.
            AutoOffsetReset = AutoOffsetReset.Earliest,
        };
    }
}
