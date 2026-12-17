using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Testcontainers.Kafka;
using TransferMoney.Shared.Kafka;

namespace TransferMoney.Kafka.IntegrationTests;

/// <summary>One Kafka broker (same image as docker-compose.yml) shared by all tests in the collection.</summary>
public sealed class KafkaFixture : IAsyncLifetime
{
    private readonly KafkaContainer _container = new KafkaBuilder("apache/kafka:4.1.1").Build();

    public string BootstrapServers => _container.GetBootstrapAddress();

    public KafkaOptions Options(string? groupId = null) =>
        new() { BootstrapServers = BootstrapServers, ClientId = "it-" + Guid.NewGuid().ToString("N")[..6], GroupId = groupId };



    public Task InitializeAsync() => _container.StartAsync();
    public Task DisposeAsync() => _container.DisposeAsync().AsTask();

    public async Task<string> CreateTopicAsync(int partitions)
    {
        var name = "it." + Guid.NewGuid().ToString("N")[..10];
        using var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = BootstrapServers }).Build();
        await admin.CreateTopicsAsync([new TopicSpecification { Name = name, NumPartitions = partitions, ReplicationFactor = 1 }]);
        return name;
    }
}

[CollectionDefinition(Name)]
public sealed class KafkaCollection : ICollectionFixture<KafkaFixture>
{
    public const string Name = "kafka";
}
