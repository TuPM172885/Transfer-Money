using Confluent.Kafka;
using TransferMoney.Shared.Kafka;

namespace TransferMoney.Kafka.IntegrationTests;

[Collection(KafkaCollection.Name)]
[Trait("Category", "Integration")]
public class KafkaBehaviorTests(KafkaFixture kafka)
{
    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(60);

    private IProducer<string, string> Producer() =>
        new ProducerBuilder<string, string>(kafka.Options().CreateProducerConfig()).Build();

    private IConsumer<string, string> Consumer(string group) =>
        new ConsumerBuilder<string, string>(kafka.Options(group).CreateConsumerConfig()).Build();

    private static string NewGroup() => "g-" + Guid.NewGuid().ToString("N")[..8];

    /// <summary>Polls until <paramref name="count"/> messages arrive or the timeout hits; does not commit.</summary>
    private static List<ConsumeResult<string, string>> ConsumeN(IConsumer<string, string> c, int count, TimeSpan timeout)
    {
        var list = new List<ConsumeResult<string, string>>();
        var deadline = DateTime.UtcNow + timeout;
        while (list.Count < count && DateTime.UtcNow < deadline)
        {
            var r = c.Consume(TimeSpan.FromMilliseconds(500));
            if (r is not null) list.Add(r);
        }
        return list;
    }

    [Theory]
    [InlineData("user-0", 1)]
    [InlineData("user-1", 2)]
    [InlineData("user-2", 2)]
    [InlineData("alice", 0)]
    public async Task Keys_map_to_same_partition_as_java_murmur2_client(string key, int expectedPartition)
    {
        var topic = await kafka.CreateTopicAsync(3);
        using var p = Producer();
        var result = await p.ProduceAsync(topic, new Message<string, string> { Key = key, Value = "v" });
        Assert.Equal(expectedPartition, result.Partition.Value);
    }

    [Fact]
    public async Task Same_key_goes_to_same_partition_in_order()
    {
        var topic = await kafka.CreateTopicAsync(3);
        using (var p = Producer())
        {
            for (var i = 0; i < 30; i++)
            {
                await p.ProduceAsync(topic, new Message<string, string> { Key = "account-A", Value = i.ToString() });
                await p.ProduceAsync(topic, new Message<string, string> { Key = "account-B", Value = i.ToString() });
            }
        }

        using var c = Consumer(NewGroup());
        c.Subscribe(topic);
        var got = ConsumeN(c, 60, Timeout);

        Assert.Equal(60, got.Count);
        foreach (var key in new[] { "account-A", "account-B" })
        {
            var forKey = got.Where(r => r.Message.Key == key).ToList();
            Assert.Equal(30, forKey.Count);
            Assert.Single(forKey.Select(r => r.Partition.Value).Distinct());
            Assert.Equal(Enumerable.Range(0, 30), forKey.Select(r => int.Parse(r.Message.Value)));
        }
    }

    [Fact]
    public async Task Consumers_in_same_group_split_partitions_and_other_group_gets_everything()
    {
        var topic = await kafka.CreateTopicAsync(3);
        var group = NewGroup();
        const int total = 60;

        using var c1 = Consumer(group);
        using var c2 = Consumer(group);
        c1.Subscribe(topic);
        c2.Subscribe(topic);

        var seen1 = new List<ConsumeResult<string, string>>();
        var seen2 = new List<ConsumeResult<string, string>>();
        using var cts = new CancellationTokenSource(Timeout);

        Task Loop(IConsumer<string, string> c, List<ConsumeResult<string, string>> sink) => Task.Run(() =>
        {
            while (!cts.IsCancellationRequested)
            {
                var r = c.Consume(TimeSpan.FromMilliseconds(300));
                if (r is not null) lock (sink) sink.Add(r);
            }
        });

        var t1 = Loop(c1, seen1);
        var t2 = Loop(c2, seen2);

        // Wait until the group has rebalanced: both members own at least one partition, together all 3.
        // (Reading Assignment from another thread is fine: the list is a snapshot.)
        await WaitUntil(() => c1.Assignment.Count > 0 && c2.Assignment.Count > 0 && c1.Assignment.Count + c2.Assignment.Count == 3);

        var a1 = c1.Assignment.Select(tp => tp.Partition.Value).ToHashSet();
        var a2 = c2.Assignment.Select(tp => tp.Partition.Value).ToHashSet();
        Assert.Empty(a1.Intersect(a2));
        Assert.Equal(3, a1.Count + a2.Count);

        using (var p = Producer())
        {
            for (var i = 0; i < total; i++)
            {
                await p.ProduceAsync(topic, new Message<string, string> { Key = $"k{i}", Value = i.ToString() });
            }
        }

        await WaitUntil(() => { lock (seen1) lock (seen2) return seen1.Count + seen2.Count >= total; });
        cts.Cancel();
        await Task.WhenAll(t1, t2);

        // Each message was consumed exactly once in the group, and each member only saw its own partitions.
        var all = seen1.Concat(seen2).Select(r => r.Message.Value).OrderBy(int.Parse).ToList();
        Assert.Equal(Enumerable.Range(0, total).Select(i => i.ToString()), all);
        Assert.All(seen1, r => Assert.Contains(r.Partition.Value, a1));
        Assert.All(seen2, r => Assert.Contains(r.Partition.Value, a2));

        // A different group has its own offsets: it receives all messages again.
        using var other = Consumer(NewGroup());
        other.Subscribe(topic);
        Assert.Equal(total, ConsumeN(other, total, Timeout).Count);
    }

    [Fact]
    public async Task Uncommitted_message_is_redelivered_after_restart()
    {
        var topic = await kafka.CreateTopicAsync(1);
        var group = NewGroup();
        using (var p = Producer())
        {
            await p.ProduceAsync(topic, new Message<string, string> { Key = "k", Value = "payment-1" });
        }

        using (var first = Consumer(group))
        {
            first.Subscribe(topic);
            var r = Assert.Single(ConsumeN(first, 1, Timeout));
            Assert.Equal("payment-1", r.Message.Value);
            // "Crash": no Commit(); Close() with auto-commit off commits nothing.
            first.Close();
        }

        using var second = Consumer(group);
        second.Subscribe(topic);
        var again = Assert.Single(ConsumeN(second, 1, Timeout));
        Assert.Equal("payment-1", again.Message.Value);
        Assert.Equal(0, again.Offset.Value);
    }

    [Fact]
    public async Task Committed_message_is_not_redelivered_but_next_one_is()
    {
        var topic = await kafka.CreateTopicAsync(1);
        var group = NewGroup();
        using (var p = Producer())
        {
            await p.ProduceAsync(topic, new Message<string, string> { Key = "k", Value = "m1" });
        }

        using (var first = Consumer(group))
        {
            first.Subscribe(topic);
            var r = Assert.Single(ConsumeN(first, 1, Timeout));
            first.Commit(r);
            first.Close();
        }

        using (var second = Consumer(group))
        {
            second.Subscribe(topic);
            // Nothing new: poll long enough to be confident (group join + fetch take a few seconds).
            Assert.Empty(ConsumeN(second, 1, TimeSpan.FromSeconds(8)));

            using (var p = Producer())
            {
                await p.ProduceAsync(topic, new Message<string, string> { Key = "k", Value = "m2" });
            }

            var next = Assert.Single(ConsumeN(second, 1, Timeout));
            Assert.Equal("m2", next.Message.Value);
            Assert.Equal(1, next.Offset.Value);
        }
    }

    private static async Task WaitUntil(Func<bool> condition)
    {
        var deadline = DateTime.UtcNow + Timeout;
        while (!condition())
        {
            if (DateTime.UtcNow > deadline) throw new TimeoutException("Condition not met in time.");
            await Task.Delay(200);
        }
    }
}
