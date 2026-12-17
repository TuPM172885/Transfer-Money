using TransferMoney.Shared.Contracts;

namespace TransferMoney.Shared.Tests;

public class TopicsTests
{
    // Mirrors docs/PLAN.md section 4.
    private static readonly Dictionary<string, int> Expected = new()
    {
        ["transfer.requested"] = 3,
        ["account.credit-requested"] = 3,
        ["account.refund-requested"] = 3,
        ["account.debited"] = 3,
        ["account.credited"] = 3,
        ["account.debit-failed"] = 3,
        ["account.credit-failed"] = 3,
        ["account.refunded"] = 3,
        ["transfer.completed"] = 3,
        ["transfer.failed"] = 3,
        ["demo.hello"] = 3,
    };

    // ADR 0004 section 2: every consumed topic <t> has <t>.retry and <t>.dlq with 1 partition.
    private static readonly string[] Consumed =
    [
        "transfer.requested", "account.credit-requested", "account.refund-requested", "account.debited",
        "account.debit-failed", "account.credited", "account.credit-failed", "account.refunded",
        "transfer.completed", "transfer.failed",
    ];

    private static Dictionary<string, int> ExpectedWithRetryAndDlq()
    {
        var all = new Dictionary<string, int>(Expected);
        foreach (var t in Consumed)
        {
            all[t + ".retry"] = 1;
            all[t + ".dlq"] = 1;
        }

        return all;
    }

    [Fact]
    public void Topic_names_are_unique_and_non_empty()
    {
        var names = Topics.All.Select(t => t.Name).ToList();
        Assert.All(names, n => Assert.False(string.IsNullOrWhiteSpace(n)));
        Assert.Equal(names.Count, names.Distinct().Count());
    }

    [Fact]
    public void Every_event_topic_exists_in_Topics_All()
    {
        var names = Topics.All.Select(t => t.Name).ToHashSet();
        Assert.All(EventTypes.All, e => Assert.Contains(e.Topic, names));
    }

    [Fact]
    public void Each_domain_topic_carries_exactly_one_event_type()
    {
        var dupes = EventTypes.All.GroupBy(e => e.Topic).Where(g => g.Count() > 1).Select(g => g.Key);
        Assert.Empty(dupes);
    }

    [Fact]
    public void Partition_counts_match_PLAN()
    {
        Assert.Equal(ExpectedWithRetryAndDlq().OrderBy(k => k.Key), Topics.All.ToDictionary(t => t.Name, t => t.Partitions).OrderBy(k => k.Key));
    }

    [Fact]
    public void Topics_All_covers_every_public_constant()
    {
        var consts = typeof(Topics).GetFields().Where(f => f.IsLiteral).Select(f => (string)f.GetRawConstantValue()!).ToHashSet();
        Assert.Equal(consts, Topics.All.Select(t => t.Name).ToHashSet());
    }

    [Fact]
    public void TopicOf_matches_registry()
    {
        var evt = new TransferRequested { CorrelationId = Guid.NewGuid(), FromAccountId = Guid.NewGuid(), ToAccountId = Guid.NewGuid(), Amount = 1m };
        Assert.Equal(Topics.TransferRequested, EventTypes.TopicOf(evt));
    }

    [Fact]
    public void Retry_and_dlq_topics_have_one_partition()
    {
        Assert.All(Topics.All.Where(t => t.Name.EndsWith(".retry") || t.Name.EndsWith(".dlq")),
            t => Assert.Equal(1, t.Partitions));
    }

    [Fact]
    public void RetryOf_and_DlqOf_append_the_suffix_for_every_WithRetryAndDlq_topic()
    {
        Assert.Equal(Consumed.Order(), Topics.WithRetryAndDlq.Order());
        var known = Topics.All.Select(t => t.Name).ToHashSet();
        Assert.All(Topics.WithRetryAndDlq, t =>
        {
            Assert.Equal(t + ".retry", Topics.RetryOf(t));
            Assert.Equal(t + ".dlq", Topics.DlqOf(t));
            Assert.Contains(Topics.RetryOf(t), known);
            Assert.Contains(Topics.DlqOf(t), known);
        });
    }

    [Theory]
    [InlineData("demo.hello")]
    [InlineData("transfer.requested.retry")]
    [InlineData("transfer.requested.dlq")]
    [InlineData("unknown.topic")]
    [InlineData("")]
    public void RetryOf_and_DlqOf_throw_for_topics_without_retry_and_dlq(string topic)
    {
        Assert.Throws<ArgumentException>(() => Topics.RetryOf(topic));
        Assert.Throws<ArgumentException>(() => Topics.DlqOf(topic));
    }
}
