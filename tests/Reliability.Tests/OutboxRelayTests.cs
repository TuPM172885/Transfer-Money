using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using TransferMoney.AccountService.Data;
using TransferMoney.Shared.Contracts;
using TransferMoney.Shared.Kafka;
using TransferMoney.Shared.Outbox;

namespace TransferMoney.Reliability.Tests;

/// <summary>OutboxPublisher against real Postgres + Kafka (auto topic creation off).</summary>
[Trait("Category", "Integration")]
public class OutboxRelayTests(InfraFixture infra) : IClassFixture<InfraFixture>
{
    /// <summary>A service-like host: AccountDbContext + AddOutbox (the relay) on a fresh database.</summary>
    private sealed class Relay(ServiceProvider provider, IReadOnlyList<IHostedService> hosted, string cs) : IAsyncDisposable
    {
        public string Cs { get; } = cs;

        public async Task StartAsync() { foreach (var h in hosted) await h.StartAsync(default); }

        public AccountDbContext NewDb() => provider.CreateScope().ServiceProvider.GetRequiredService<AccountDbContext>();

        public async ValueTask DisposeAsync()
        {
            foreach (var h in hosted) await h.StopAsync(default);
            await provider.DisposeAsync();
        }
    }

    private async Task<Relay> NewRelayAsync()
    {
        var cs = await infra.CreateAccountDatabaseAsync();
        var config = new ConfigurationBuilder()
            .AddInMemoryCollection(new Dictionary<string, string?> { ["Kafka:BootstrapServers"] = infra.Bootstrap })
            .Build();

        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton<IConfiguration>(config);
        services.AddSingleton<OutboxSignalInterceptor>();
        services.AddDbContext<AccountDbContext>((sp, o) => o.UseNpgsql(cs).UseSnakeCaseNamingConvention()
            .AddInterceptors(sp.GetRequiredService<OutboxSignalInterceptor>()));
        services.AddKafkaOptions(config);
        services.AddOutbox<AccountDbContext>();

        var provider = services.BuildServiceProvider();
        var hosted = provider.GetServices<IHostedService>().ToList();
        return new Relay(provider, hosted, cs);
    }

    private static AccountCredited NewEvent(Guid? correlationId = null) => new()
    {
        CorrelationId = correlationId ?? Guid.NewGuid(),
        AccountId = Guid.NewGuid(),
        Amount = 1m,
    };

    private static async Task<List<OutboxMessage>> RowsAsync(Relay relay, params Guid[] eventIds)
    {
        await using var db = InfraFixture.NewAccountContext(relay.Cs);
        return await db.Set<OutboxMessage>().AsNoTracking().Where(m => eventIds.Contains(m.EventId)).OrderBy(m => m.Id).ToListAsync();
    }

    [Fact]
    public async Task Committed_rows_are_sent_in_id_order_and_marked_sent()
    {
        await using var relay = await NewRelayAsync();
        const string key = "order-key";
        var events = Enumerable.Range(0, 8).Select(_ => NewEvent()).ToList();

        // Rows written by several separate committed transactions, in order.
        foreach (var evt in events)
        {
            using var scope = relay.NewDb();
            await using var tx = await scope.Database.BeginTransactionAsync();
            new EfOutbox<AccountDbContext>(scope).Add(evt, key);
            await scope.SaveChangesAsync();
            await tx.CommitAsync();
        }

        await relay.StartAsync();
        var ids = events.Select(e => e.EventId).ToHashSet();

        var rows = await InfraFixture.PollAsync(() => RowsAsync(relay, [.. ids]), r => r.Count == 8 && r.All(x => x.SentAt is not null),
            what: "all outbox rows sent");
        Assert.All(rows, r => Assert.Equal(0, r.Attempts));
        Assert.Equal(events.Select(e => e.EventId), rows.Select(r => r.EventId)); // id order = insert order

        // Same key -> same partition, so the offsets in Kafka show the send order.
        var read = infra.ReadTopic(Topics.AccountCredited, m => m.Count(x => ids.Contains(x.EventId)) >= 8)
            .Where(m => ids.Contains(m.EventId)).ToList();
        Assert.Equal(8, read.Count);
        Assert.Single(read.Select(m => m.Partition).Distinct());
        Assert.Equal(events.Select(e => e.EventId), read.OrderBy(m => m.Offset).Select(m => m.EventId));
        Assert.All(read, m => Assert.Equal(key, m.Key));
    }

    [Fact]
    public async Task Rolled_back_transaction_sends_nothing()
    {
        await using var relay = await NewRelayAsync();
        await relay.StartAsync();
        var rolledBack = NewEvent();
        var committed = NewEvent();

        using (var scope = relay.NewDb())
        {
            await using var tx = await scope.Database.BeginTransactionAsync();
            new EfOutbox<AccountDbContext>(scope).Add(rolledBack, "k");
            await scope.SaveChangesAsync();
            await tx.RollbackAsync();
        }

        using (var scope = relay.NewDb())
        {
            await using var tx = await scope.Database.BeginTransactionAsync();
            new EfOutbox<AccountDbContext>(scope).Add(committed, "k");
            await scope.SaveChangesAsync();
            await tx.CommitAsync();
        }

        await InfraFixture.PollAsync(() => RowsAsync(relay, committed.EventId), r => r.Count == 1 && r[0].SentAt is not null, what: "committed row sent");

        // The committed one is on Kafka (so the relay has been through the table since the rollback); the rolled back one is not.
        var read = infra.ReadTopic(Topics.AccountCredited, m => m.Any(x => x.EventId == committed.EventId));
        Assert.Contains(read, m => m.EventId == committed.EventId);
        Assert.DoesNotContain(read, m => m.EventId == rolledBack.EventId);
        Assert.Empty(await RowsAsync(relay, rolledBack.EventId));
    }

    [Fact]
    public async Task A_failing_row_stops_the_batch_keeps_earlier_rows_sent_and_recovers_when_the_topic_exists()
    {
        await using var relay = await NewRelayAsync();
        var missingTopic = "qa.missing." + Guid.NewGuid().ToString("N")[..8];
        var first = NewEvent();
        var third = NewEvent();
        var badEventId = Guid.NewGuid();

        // Row order: first (ok) -> bad (topic does not exist, auto-create is off) -> third (ok). Written before the relay starts
        // so they land in one batch.
        await using (var db = InfraFixture.NewAccountContext(relay.Cs))
        {
            new EfOutbox<AccountDbContext>(db).Add(first, "k");
            await db.SaveChangesAsync();
            db.Set<OutboxMessage>().Add(new OutboxMessage
            {
                EventId = badEventId,
                Topic = missingTopic,
                MessageKey = "k",
                EventType = "AccountCredited",
                Payload = EventSerializer.Serialize(NewEvent() with { EventId = badEventId }),
                CreatedAt = DateTimeOffset.UtcNow,
            });
            await db.SaveChangesAsync();
            new EfOutbox<AccountDbContext>(db).Add(third, "k");
            await db.SaveChangesAsync();
        }

        await relay.StartAsync();

        // Wait for the failure to be recorded on the bad row.
        var rows = await InfraFixture.PollAsync(() => RowsAsync(relay, first.EventId, badEventId, third.EventId),
            r => r.Count == 3 && r[1].Attempts >= 1, timeout: TimeSpan.FromSeconds(90), what: "bad row attempts >= 1");
        Assert.NotNull(rows[0].SentAt); // earlier row keeps its sent_at
        Assert.Null(rows[1].SentAt);
        Assert.False(string.IsNullOrWhiteSpace(rows[1].LastError));
        Assert.Equal(0, rows[0].Attempts);
        Assert.Null(rows[2].SentAt);    // later row NOT sent: order preserved
        Assert.Equal(0, rows[2].Attempts);

        // Still blocked a bit later (the relay retries the bad row, never skips it).
        await Task.Delay(TimeSpan.FromSeconds(3));
        rows = await RowsAsync(relay, first.EventId, badEventId, third.EventId);
        Assert.Null(rows[2].SentAt);
        var onKafka = infra.ReadTopic(Topics.AccountCredited, m => m.Any(x => x.EventId == first.EventId));
        Assert.Contains(onKafka, m => m.EventId == first.EventId);
        Assert.DoesNotContain(onKafka, m => m.EventId == third.EventId);

        // Fix the cause: the topic appears -> relay recovers, sends the bad row, then the later one.
        await infra.CreateTopicsAsync([(missingTopic, 1)]);
        rows = await InfraFixture.PollAsync(() => RowsAsync(relay, first.EventId, badEventId, third.EventId),
            r => r.Count == 3 && r.All(x => x.SentAt is not null), timeout: TimeSpan.FromSeconds(120), what: "relay recovered");
        Assert.True(rows[1].Attempts >= 1);

        Assert.Contains(infra.ReadTopic(missingTopic, m => m.Any(x => x.EventId == badEventId)), m => m.EventId == badEventId);
        Assert.Contains(infra.ReadTopic(Topics.AccountCredited, m => m.Any(x => x.EventId == third.EventId)), m => m.EventId == third.EventId);
    }
}
