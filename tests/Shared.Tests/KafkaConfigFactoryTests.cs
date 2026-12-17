using Confluent.Kafka;
using TransferMoney.Shared.Kafka;

namespace TransferMoney.Shared.Tests;

public class KafkaConfigFactoryTests
{
    private static readonly KafkaOptions Options = new() { BootstrapServers = "b:9092", ClientId = "cid", GroupId = "g1" };

    [Fact]
    public void Producer_is_idempotent_with_acks_all()
    {
        var c = Options.CreateProducerConfig();
        Assert.Equal(Acks.All, c.Acks);
        Assert.True(c.EnableIdempotence);
        Assert.Equal("b:9092", c.BootstrapServers);
        Assert.Equal("cid", c.ClientId);
    }

    [Fact]
    public void Producer_uses_murmur2_partitioner_like_the_java_client()
    {
        Assert.Equal(Partitioner.Murmur2Random, Options.CreateProducerConfig().Partitioner);
    }

    [Fact]
    public void Consumer_has_manual_commit_and_uses_options_group()
    {
        var c = Options.CreateConsumerConfig();
        Assert.False(c.EnableAutoCommit);
        Assert.Equal("g1", c.GroupId);
        Assert.Equal(AutoOffsetReset.Earliest, c.AutoOffsetReset);
        Assert.Equal("b:9092", c.BootstrapServers);
    }

    [Fact]
    public void Explicit_group_overrides_options()
    {
        Assert.Equal("other", Options.CreateConsumerConfig("other").GroupId);
    }

    [Theory]
    [InlineData(null)]
    [InlineData("")]
    [InlineData("   ")]
    public void Consumer_without_group_id_throws(string? group)
    {
        var o = new KafkaOptions { GroupId = group };
        Assert.Throws<InvalidOperationException>(() => o.CreateConsumerConfig());
    }
}
