using System.Collections.Concurrent;
using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Http.Connections;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.AspNetCore.SignalR.Client;
using Microsoft.Extensions.DependencyInjection;
using Serilog.Core;
using Serilog.Events;
using TransferMoney.AccountService.Data;
using TransferMoney.NotificationService.Consumers;
using TransferMoney.NotificationService.Hubs;
using TransferMoney.Shared.Contracts;

namespace TransferMoney.EndToEnd.Tests;

/// <summary>Collects the "Pushed {Status} for transfer {TransferId}" log lines of TransferNotifier (every push, connected client or not).</summary>
public sealed class PushLog : ILogEventSink
{
    public ConcurrentQueue<(string Status, Guid TransferId)> Pushes { get; } = new();

    public void Emit(LogEvent e)
    {
        if (e.MessageTemplate.Text.StartsWith("Pushed {Status}", StringComparison.Ordinal)
            && e.Properties.TryGetValue("Status", out var s) && e.Properties.TryGetValue("TransferId", out var t))
        {
            Pushes.Enqueue((s.ToString().Trim('"'), Guid.Parse(t.ToString().Trim('"'))));
        }
    }
}

/// <summary>
/// NotificationService in-process against the stack's Kafka. Before it starts, an OLD TransferCompleted is produced:
/// the service's groups are new, so AutoOffsetReset.Latest must make them skip it.
/// </summary>
public sealed class NotificationFixture(StackFixture stack) : IAsyncLifetime
{
    private WebApplicationFactory<TransferNotifier>? _factory;

    public PushLog Log { get; } = new();
    public Guid OldTransferId { get; } = Guid.NewGuid();

    public async Task InitializeAsync()
    {
        var old = new TransferCompleted { CorrelationId = OldTransferId, FromAccountId = Guid.NewGuid(), ToAccountId = Guid.NewGuid(), Amount = 1m };
        using (var producer = new ProducerBuilder<string, byte[]>(new ProducerConfig { BootstrapServers = stack.Bootstrap, Acks = Acks.All }).Build())
        {
            await producer.ProduceAsync(Topics.TransferCompleted, new Message<string, byte[]>
            {
                Key = old.FromAccountId.ToString("D"),
                Value = EventSerializer.Serialize(old),
            });
        }

        _factory = new WebApplicationFactory<TransferNotifier>().WithWebHostBuilder(b =>
        {
            b.UseSetting("Kafka:BootstrapServers", stack.Bootstrap);
            b.ConfigureServices(s => s.AddSingleton<ILogEventSink>(Log));
        });
        _ = _factory.Server; // starts the host and the four consumers
        await WaitForGroupsAsync();
        await Task.Delay(1500); // let the "latest" positions resolve after the assignment
    }

    public async Task DisposeAsync()
    {
        if (_factory is not null)
        {
            await _factory.DisposeAsync();
        }
    }

    private async Task WaitForGroupsAsync()
    {
        var groups = new[] { Topics.AccountDebited, Topics.AccountCreditFailed, Topics.TransferCompleted, Topics.TransferFailed }
            .Select(t => $"notification-service.{t.Replace('.', '-')}").ToList();
        using var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = stack.Bootstrap }).Build();
        var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(60);
        while (DateTime.UtcNow < deadline)
        {
            try
            {
                var described = await admin.DescribeConsumerGroupsAsync(groups);
                if (described.ConsumerGroupDescriptions.All(g => g.State == ConsumerGroupState.Stable && g.Members.Any(m => m.Assignment.TopicPartitions.Count > 0)))
                {
                    return;
                }
            }
            catch (DescribeConsumerGroupsException)
            {
            }

            await Task.Delay(500);
        }

        throw new TimeoutException("NotificationService consumers were not assigned in time");
    }

    public async Task<HubConnection> ConnectAsync(Guid? subscribeTo, ConcurrentQueue<TransferUpdate> into)
    {
        var connection = new HubConnectionBuilder()
            .WithUrl(new Uri(_factory!.Server.BaseAddress, "/hubs/transfers"), o =>
            {
                o.HttpMessageHandlerFactory = _ => _factory.Server.CreateHandler();
                o.Transports = HttpTransportType.LongPolling; // TestServer has no real sockets
            })
            .Build();
        connection.On<TransferUpdate>("TransferUpdated", into.Enqueue);
        await connection.StartAsync();
        if (subscribeTo is { } id)
        {
            await connection.InvokeAsync("Subscribe", id);
        }

        return connection;
    }
}

[Collection(StackCollection.Name)]
[Trait("Category", "EndToEnd")]
public class NotificationTests(StackFixture stack, NotificationFixture notifications) : IClassFixture<NotificationFixture>
{
    private static async Task<List<TransferUpdate>> WaitForAsync(ConcurrentQueue<TransferUpdate> got, Guid transferId, params string[] statuses)
    {
        var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(60);
        while (DateTime.UtcNow < deadline)
        {
            var mine = got.Where(u => u.TransferId == transferId).ToList();
            if (statuses.All(s => mine.Any(u => u.Status == s)))
            {
                return mine;
            }

            await Task.Delay(200);
        }

        throw new TimeoutException($"Expected {string.Join(",", statuses)} for {transferId}; got: " +
            string.Join(",", got.Where(u => u.TransferId == transferId).Select(u => u.Status)));
    }

    [Fact]
    public async Task Successful_transfer_pushes_DEBITED_and_COMPLETED()
    {
        var from = await stack.NewAccountAsync(100m);
        var to = await stack.NewAccountAsync(0m);
        var got = new ConcurrentQueue<TransferUpdate>();
        await using var connection = await notifications.ConnectAsync(from, got);

        var transferId = await stack.CreateTransferAsync(from, to, 25m);

        var updates = await WaitForAsync(got, transferId, TransferStatuses.Debited, TransferStatuses.Completed);
        var debited = updates.First(u => u.Status == TransferStatuses.Debited);
        Assert.Equal(from, debited.FromAccountId);
        Assert.Equal(25m, debited.Amount);
        var completed = updates.First(u => u.Status == TransferStatuses.Completed);
        Assert.Equal(from, completed.FromAccountId);
        Assert.Equal(to, completed.ToAccountId);
        Assert.DoesNotContain(updates, u => u.Status is TransferStatuses.Failed or TransferStatuses.Refunding);
    }

    [Fact]
    public async Task Transfer_to_locked_account_pushes_DEBITED_REFUNDING_and_FAILED()
    {
        var from = await stack.NewAccountAsync(100m);
        var got = new ConcurrentQueue<TransferUpdate>();
        await using var connection = await notifications.ConnectAsync(from, got);

        var transferId = await stack.CreateTransferAsync(from, DemoAccounts.Dave, 10m);

        var updates = await WaitForAsync(got, transferId, TransferStatuses.Debited, TransferStatuses.Refunding, TransferStatuses.Failed);
        Assert.Equal(DemoAccounts.Dave, updates.First(u => u.Status == TransferStatuses.Refunding).ToAccountId);
        Assert.False(string.IsNullOrEmpty(updates.First(u => u.Status == TransferStatuses.Failed).Reason));
        Assert.DoesNotContain(updates, u => u.Status == TransferStatuses.Completed);
    }

    [Fact]
    public async Task Events_produced_before_the_service_started_are_not_replayed()
    {
        // A later event proves the service is consuming; the old one sits before it in the same topic.
        var from = await stack.NewAccountAsync(100m);
        var to = await stack.NewAccountAsync(0m);
        var got = new ConcurrentQueue<TransferUpdate>();
        await using var connection = await notifications.ConnectAsync(null, got); // "all" group, no Subscribe

        var transferId = await stack.CreateTransferAsync(from, to, 1m);
        await WaitForAsync(got, transferId, TransferStatuses.Completed);
        await Task.Delay(2000);

        Assert.DoesNotContain(got, u => u.TransferId == notifications.OldTransferId);
        Assert.DoesNotContain(notifications.Log.Pushes, p => p.TransferId == notifications.OldTransferId);
    }
}
