using Confluent.Kafka;
using System.Collections.Concurrent;
using System.Text;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using TransferMoney.Shared.Contracts;
using TransferMoney.Shared.Kafka;

namespace TransferMoney.Reliability.Tests;

/// <summary>One handler invocation seen by <see cref="ProbeHandler{TEvent}"/>.</summary>
public sealed record Invocation(Guid EventId, int RetryRound, string Topic, string ConsumerGroup, DateTime At);

/// <summary>Records every call and fails according to <see cref="Behavior"/>. Shared by the handlers of one test host.</summary>
public sealed class HandlerProbe
{
    public ConcurrentQueue<Invocation> Calls { get; } = new();

    /// <summary>Called before the call is recorded as successful; may throw. Argument = number of earlier calls for the same eventId.</summary>
    public Func<Guid, int, Exception?> Behavior { get; set; } = (_, _) => null;

    public IReadOnlyList<Invocation> For(Guid eventId) => [.. Calls.Where(c => c.EventId == eventId)];
}

public sealed class ProbeHandler<TEvent>(HandlerProbe probe) : IKafkaHandler<TEvent>
    where TEvent : IntegrationEvent
{
    public Task HandleAsync(TEvent evt, KafkaMessageContext context, CancellationToken ct)
    {
        var earlier = probe.Calls.Count(c => c.EventId == evt.EventId);
        probe.Calls.Enqueue(new Invocation(evt.EventId, context.RetryRound, context.Raw.Topic, context.ConsumerGroup, DateTime.UtcNow));
        if (probe.Behavior(evt.EventId, earlier) is { } ex)
        {
            throw ex;
        }

        return Task.CompletedTask;
    }
}

/// <summary>
/// The retry/DLQ policy of ADR 0004 against a real broker, with a stand-alone consumer host (no database) whose handler is
/// a probe: poison to DLQ, transient error healed in place, permanent error through every round into the DLQ.
/// </summary>
[Collection(RetryDlqCollection.Name)]
[Trait("Category", "EndToEnd")]
public class RetryPolicyTests(RetryDlqFixture infra)
{
    private static readonly string[] Wanted = [MessageHeaders.OriginalTopic, MessageHeaders.OriginalPartition, MessageHeaders.OriginalOffset,
        MessageHeaders.ConsumerGroup, MessageHeaders.RetryCount, MessageHeaders.Error, MessageHeaders.ErrorType];

    /// <summary>Starts a consumer host for <typeparamref name="TEvent"/> with the fixture's short retry settings.</summary>
    private async Task<(IHost Host, HandlerProbe Probe, string Group)> StartHostAsync<TEvent>(string? service = null)
        where TEvent : IntegrationEvent
    {
        service ??= "probe-" + Guid.NewGuid().ToString("N")[..8];
        var builder = Host.CreateApplicationBuilder();
        builder.Logging.ClearProviders();
        builder.Configuration.AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["Kafka:BootstrapServers"] = infra.Bootstrap,
            ["Kafka:ClientId"] = service,
            ["Kafka:Retry:InPlaceAttempts"] = RetryDlqFixture.InPlaceAttempts.ToString(),
            ["Kafka:Retry:RetryDelays:0"] = RetryDlqFixture.RetryDelay.ToString(),
            ["Kafka:Retry:RetryDelays:1"] = RetryDlqFixture.RetryDelay.ToString(),
            ["Kafka:Retry:RetryDelays:2"] = RetryDlqFixture.RetryDelay.ToString(),
        });
        var probe = new HandlerProbe();
        builder.Services.AddSingleton(probe);
        builder.Services.AddKafkaOptions(builder.Configuration);
        builder.Services.AddKafkaConsumer<TEvent, ProbeHandler<TEvent>>(service);
        var host = builder.Build();
        await host.StartAsync();
        var topic = EventTypes.All.Single(e => e.ClrType == typeof(TEvent)).Topic;
        return (host, probe, ConsumerGroupNames.For(service, topic));
    }

    private static TransferCompleted NewCompleted() => new()
    {
        CorrelationId = Guid.NewGuid(), FromAccountId = Guid.NewGuid(), ToAccountId = Guid.NewGuid(), Amount = 1m,
    };

    private Task ProduceCompletedAsync(TransferCompleted evt, string key) =>
        infra.ProduceAsync(Topics.TransferCompleted, key, EventSerializer.Serialize(evt), evt.EventType);

    private static async Task WaitAsync(Func<bool> condition, string what, TimeSpan? timeout = null) =>
        await InfraFixture.PollAsync(() => Task.FromResult(condition()), c => c, timeout ?? TimeSpan.FromSeconds(60), what);

    [Fact]
    public async Task Poison_json_goes_straight_to_the_dlq_with_original_bytes_and_the_consumer_continues()
    {
        var (host, probe, group) = await StartHostAsync<TransferCompleted>();
        using var _h = host;

        var key = "poison-" + Guid.NewGuid().ToString("N");
        var garbage = Encoding.UTF8.GetBytes("{\"eventType\":\"TransferCompleted\", this is not json");
        await infra.ProduceRawAsync(Topics.TransferCompleted, key, garbage, new Dictionary<string, string> { [MessageHeaders.EventType] = "TransferCompleted" });
        // A good message with the same key right behind it: it must still be handled.
        var good = NewCompleted();
        await ProduceCompletedAsync(good, key);

        var dlq = infra.ReadRaw(Topics.DlqOf(Topics.TransferCompleted), m => m.Any(x => x.Key == key));
        var copy = Assert.Single(dlq, m => m.Key == key);
        Assert.Equal(garbage, copy.Value);
        Assert.Equal("0", copy.Header(MessageHeaders.RetryCount));
        Assert.Contains("Json", copy.Header(MessageHeaders.ErrorType));
        Assert.False(string.IsNullOrEmpty(copy.Header(MessageHeaders.Error)));
        Assert.Equal(Topics.TransferCompleted, copy.Header(MessageHeaders.OriginalTopic));
        Assert.True(int.TryParse(copy.Header(MessageHeaders.OriginalPartition), out _));
        Assert.True(long.TryParse(copy.Header(MessageHeaders.OriginalOffset), out _));
        Assert.Equal(group, copy.Header(MessageHeaders.ConsumerGroup));
        Assert.Equal("TransferCompleted", copy.Header(MessageHeaders.EventType)); // original header kept
        Assert.False(copy.Headers.ContainsKey(MessageHeaders.RetryNotBefore));

        await WaitAsync(() => probe.For(good.EventId).Count == 1, "consumer continued with the next message");
        Assert.DoesNotContain(infra.ReadRaw(Topics.RetryOf(Topics.TransferCompleted), timeout: TimeSpan.FromSeconds(3)), m => m.Key == key);
        Assert.DoesNotContain(probe.For(good.EventId), c => c.RetryRound > 0);
        await host.StopAsync();
    }

    [Fact]
    public async Task Unknown_event_type_is_poison_too()
    {
        var (host, _, group) = await StartHostAsync<TransferCompleted>();
        using var _h = host;

        var key = "unknown-" + Guid.NewGuid().ToString("N");
        var bytes = Encoding.UTF8.GetBytes("{\"eventType\":\"SomethingElse\",\"eventId\":\"" + Guid.NewGuid() + "\"}");
        await infra.ProduceRawAsync(Topics.TransferCompleted, key, bytes, new Dictionary<string, string>());

        var copy = Assert.Single(infra.ReadRaw(Topics.DlqOf(Topics.TransferCompleted), m => m.Any(x => x.Key == key)), m => m.Key == key);
        Assert.Equal("0", copy.Header(MessageHeaders.RetryCount));
        Assert.Contains("UnknownEventType", copy.Header(MessageHeaders.ErrorType));
        Assert.Equal(group, copy.Header(MessageHeaders.ConsumerGroup));
        await host.StopAsync();
    }

    [Fact]
    public async Task Transient_error_that_succeeds_on_the_second_in_place_attempt_never_reaches_the_retry_topic()
    {
        var (host, probe, _) = await StartHostAsync<TransferCompleted>();
        using var _h = host;

        var evt = NewCompleted();
        probe.Behavior = (id, earlier) => id == evt.EventId && earlier == 0 ? new InvalidOperationException("transient") : null;
        var key = evt.FromAccountId.ToString("D");
        await ProduceCompletedAsync(evt, key);

        await WaitAsync(() => probe.For(evt.EventId).Count >= 2, "second in-place attempt");
        await Task.Delay(RetryDlqFixture.RetryDelay * 3); // time enough for a (wrong) .retry copy to be made and consumed
        var calls = probe.For(evt.EventId);
        Assert.Equal(2, calls.Count);
        Assert.All(calls, c => Assert.Equal(0, c.RetryRound));
        Assert.All(calls, c => Assert.Equal(Topics.TransferCompleted, c.Topic));

        var retry = infra.ReadRaw(Topics.RetryOf(Topics.TransferCompleted), timeout: TimeSpan.FromSeconds(3));
        Assert.DoesNotContain(retry, m => m.Key == key);
        var dlq = infra.ReadRaw(Topics.DlqOf(Topics.TransferCompleted), timeout: TimeSpan.FromSeconds(3));
        Assert.DoesNotContain(dlq, m => m.Key == key);
        await host.StopAsync();
    }

    [Fact]
    public async Task Permanent_error_runs_in_place_attempts_then_every_retry_round_then_lands_in_the_dlq()
    {
        var (host, probe, group) = await StartHostAsync<TransferCompleted>();
        using var _h = host;

        var evt = NewCompleted();
        probe.Behavior = (id, _) => id == evt.EventId ? new InvalidOperationException("permanent failure") : null;
        var key = evt.FromAccountId.ToString("D");
        var bytes = EventSerializer.Serialize(evt);
        await infra.ProduceAsync(Topics.TransferCompleted, key, bytes, evt.EventType);

        var dlq = infra.ReadRaw(Topics.DlqOf(Topics.TransferCompleted), m => m.Any(x => x.Key == key), TimeSpan.FromSeconds(60));
        var dead = Assert.Single(dlq, m => m.Key == key);

        // Handler calls: InPlaceAttempts on the original topic (round 0), then one call per retry round.
        var calls = probe.For(evt.EventId);
        Assert.Equal(RetryDlqFixture.InPlaceAttempts + RetryDlqFixture.RetryRounds, calls.Count);
        Assert.Equal(RetryDlqFixture.InPlaceAttempts, calls.Count(c => c.RetryRound == 0 && c.Topic == Topics.TransferCompleted));
        for (var round = 1; round <= RetryDlqFixture.RetryRounds; round++)
        {
            Assert.Single(calls, c => c.RetryRound == round && c.Topic == Topics.RetryOf(Topics.TransferCompleted));
        }

        // Inbox group handed to the handler is always the main group, also on the retry topic.
        Assert.All(calls, c => Assert.Equal(group, c.ConsumerGroup));

        // .retry holds one copy per round with x-retry-count 1..N; x-original-* and x-consumer-group never change.
        var retry = infra.ReadRaw(Topics.RetryOf(Topics.TransferCompleted), m => m.Count(x => x.Key == key) >= RetryDlqFixture.RetryRounds, TimeSpan.FromSeconds(15))
            .Where(m => m.Key == key).ToList();
        Assert.Equal(RetryDlqFixture.RetryRounds, retry.Count);
        Assert.Equal(Enumerable.Range(1, RetryDlqFixture.RetryRounds).Select(i => i.ToString()), retry.Select(m => m.Header(MessageHeaders.RetryCount)));
        foreach (var name in new[] { MessageHeaders.OriginalTopic, MessageHeaders.OriginalPartition, MessageHeaders.OriginalOffset, MessageHeaders.ConsumerGroup })
        {
            Assert.Single(retry.Select(m => m.Header(name)).Append(dead.Header(name)).Distinct());
        }

        Assert.Equal(Topics.TransferCompleted, retry[0].Header(MessageHeaders.OriginalTopic));
        Assert.Equal(group, retry[0].Header(MessageHeaders.ConsumerGroup));
        Assert.All(retry, m => Assert.Equal(bytes, m.Value));
        Assert.All(retry, m => Assert.Contains("InvalidOperationException", m.Header(MessageHeaders.ErrorType)));

        // The retry worker honours x-retry-not-before: a round is never processed earlier than its not-before ...
        var retryCalls = calls.Where(c => c.RetryRound > 0).OrderBy(c => c.RetryRound).ToList();
        for (var i = 0; i < retry.Count; i++)
        {
            var notBefore = DateTimeOffset.FromUnixTimeMilliseconds(retry[i].LongHeader(MessageHeaders.RetryNotBefore)).UtcDateTime;
            Assert.True(retryCalls[i].At >= notBefore - TimeSpan.FromMilliseconds(50),
                $"round {i + 1} handled at {retryCalls[i].At:HH:mm:ss.fff}, before not-before {notBefore:HH:mm:ss.fff}");
        }

        // ... and consecutive rounds are at least the configured delay apart.
        for (var i = 1; i < retry.Count; i++)
        {
            Assert.True(retry[i].LongHeader(MessageHeaders.RetryNotBefore) - retry[i - 1].LongHeader(MessageHeaders.RetryNotBefore) >= RetryDlqFixture.RetryDelay.TotalMilliseconds,
                "not-before of consecutive rounds must be at least one delay apart");
            Assert.True(retry[i].Timestamp - retry[i - 1].Timestamp >= RetryDlqFixture.RetryDelay - TimeSpan.FromMilliseconds(150),
                $"copies produced {(retry[i].Timestamp - retry[i - 1].Timestamp).TotalMilliseconds} ms apart");
        }

        // DLQ: same bytes and key, x-retry-count = rounds done, no not-before, error recorded.
        Assert.Equal(bytes, dead.Value);
        Assert.Equal(RetryDlqFixture.RetryRounds.ToString(), dead.Header(MessageHeaders.RetryCount));
        Assert.Contains("InvalidOperationException", dead.Header(MessageHeaders.ErrorType));
        Assert.Contains("permanent failure", dead.Header(MessageHeaders.Error));
        Assert.False(dead.Headers.ContainsKey(MessageHeaders.RetryNotBefore));
        Assert.Equal("TransferCompleted", dead.Header(MessageHeaders.EventType));

        // Nothing is processed after the DLQ.
        await Task.Delay(RetryDlqFixture.RetryDelay * 2);
        Assert.Equal(RetryDlqFixture.InPlaceAttempts + RetryDlqFixture.RetryRounds, probe.For(evt.EventId).Count);
        await host.StopAsync();
    }

    [Fact]
    public async Task Retry_worker_runs_a_message_whose_not_before_is_missing_immediately_and_commits_on_success()
    {
        var (host, probe, group) = await StartHostAsync<TransferCompleted>();
        using var _h = host;

        var evt = NewCompleted();
        var key = evt.FromAccountId.ToString("D");
        // A hand-made copy on .retry: no x-retry-not-before, x-consumer-group of the main group.
        await infra.ProduceRawAsync(Topics.RetryOf(Topics.TransferCompleted), key, EventSerializer.Serialize(evt), new Dictionary<string, string>
        {
            [MessageHeaders.EventType] = evt.EventType,
            [MessageHeaders.ConsumerGroup] = group,
            [MessageHeaders.RetryCount] = "1",
        });

        await WaitAsync(() => probe.For(evt.EventId).Count == 1, "retry worker handled the copy");
        var call = Assert.Single(probe.For(evt.EventId));
        Assert.Equal(1, call.RetryRound);
        Assert.Equal(group, call.ConsumerGroup);
        await Task.Delay(RetryDlqFixture.RetryDelay * 2);
        Assert.Single(probe.For(evt.EventId)); // success: committed, not handled again, no DLQ
        await host.StopAsync();
    }
    [Fact]
    public async Task Retry_worker_skips_and_commits_a_copy_that_belongs_to_another_consumer_group()
    {
        var service = "probe-" + Guid.NewGuid().ToString("N")[..8];
        var (host, probe, group) = await StartHostAsync<TransferCompleted>(service);
        using var _h = host;
        var retryTopic = Topics.RetryOf(Topics.TransferCompleted);
        var retryGroup = ConsumerGroupNames.For(service, retryTopic);

        var foreign = NewCompleted();
        var mine = NewCompleted();
        var headers = (string owner) => new Dictionary<string, string>
        {
            [MessageHeaders.EventType] = "TransferCompleted",
            [MessageHeaders.ConsumerGroup] = owner,
            [MessageHeaders.RetryCount] = "1",
        };
        // The copy of ANOTHER group (e.g. notification-service) lands in the shared .retry topic first, ours right behind it.
        await infra.ProduceRawAsync(retryTopic, foreign.FromAccountId.ToString("D"), EventSerializer.Serialize(foreign), headers("other-service.transfer-completed"));
        await infra.ProduceRawAsync(retryTopic, mine.FromAccountId.ToString("D"), EventSerializer.Serialize(mine), headers(group));

        await WaitAsync(() => probe.For(mine.EventId).Count == 1, "retry worker handled its own copy");
        Assert.Empty(probe.For(foreign.EventId)); // the handler never saw the other group's copy
        await Task.Delay(RetryDlqFixture.RetryDelay * 2);
        Assert.Empty(probe.For(foreign.EventId));
        Assert.Single(probe.For(mine.EventId));
        // Skipped means committed, not left behind: no DLQ copy and the group's committed offsets cover both messages.
        Assert.DoesNotContain(infra.ReadRaw(Topics.DlqOf(Topics.TransferCompleted), timeout: TimeSpan.FromSeconds(2)),
            m => m.Key == foreign.FromAccountId.ToString("D"));
        await host.StopAsync();

        using var reader = new ConsumerBuilder<string, byte[]>(new ConsumerConfig { BootstrapServers = infra.Bootstrap, GroupId = retryGroup }).Build();
        var partitions = infra.ReadRaw(retryTopic, m => m.Count(x => x.Key == foreign.FromAccountId.ToString("D") || x.Key == mine.FromAccountId.ToString("D")) == 2);
        var foreignMsg = Assert.Single(partitions, m => m.Key == foreign.FromAccountId.ToString("D"));
        var committed = reader.Committed([new TopicPartition(retryTopic, foreignMsg.Partition)], TimeSpan.FromSeconds(10)).Single();
        Assert.True(committed.Offset.Value > foreignMsg.Offset,
            $"committed {committed.Offset.Value} must be past the foreign copy at {foreignMsg.Offset}");
    }
}
