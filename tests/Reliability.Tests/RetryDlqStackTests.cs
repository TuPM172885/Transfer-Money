using System.Diagnostics;
using System.Text;
using TransferMoney.AccountService.Consumers;
using TransferMoney.AccountService.Data;
using TransferMoney.Shared.Contracts;
using TransferMoney.Shared.Kafka;

namespace TransferMoney.Reliability.Tests;

/// <summary>Compensation, inbox-under-main-group and DLQ replay with Transfer Service + Account Service (ADR 0004).</summary>
[Collection(RetryDlqCollection.Name)]
[Trait("Category", "EndToEnd")]
public class RetryDlqStackTests(RetryDlqFixture stack)
{
    private static readonly string DebitGroup = ConsumerGroups.For(Topics.TransferRequested);

    private Task<long> Count(string sql, params (string, object)[] args) => stack.AccountCountAsync(sql, args);

    private Task<long> Ledger(Guid transferId, string type) =>
        Count("SELECT count(*) FROM ledger_entries WHERE transfer_id = @t AND type = @ty", ("t", transferId), ("ty", type));

    private Task<long> OutboxOf(Guid transferId, string eventType) =>
        Count("SELECT count(*) FROM outbox_messages WHERE event_type = @t AND convert_from(payload, 'UTF8') LIKE @p",
            ("t", eventType), ("p", $"%{transferId:D}%"));

    [Fact]
    public async Task Transfer_to_a_locked_account_is_refunded_and_ends_FAILED()
    {
        var from = await stack.NewAccountAsync(100m);

        var transferId = await stack.PostTransferAsync(from, DemoAccounts.Dave, 25m);
        var done = await stack.WaitForStatusAsync(transferId, "FAILED");
        await InfraFixture.PollAsync(() => stack.BalanceAsync(from), b => b == 100m, what: "source balance restored");

        Assert.Equal("ACCOUNT_NOT_ACTIVE", done.GetProperty("failureReason").GetString());
        Assert.Equal(100m, await stack.BalanceAsync(from));
        Assert.Equal(300m, await stack.BalanceAsync(DemoAccounts.Dave));
        Assert.Equal(1, await Ledger(transferId, "DEBIT"));
        Assert.Equal(1, await Ledger(transferId, "REFUND"));
        Assert.Equal(0, await Ledger(transferId, "CREDIT"));
        Assert.Equal(1, await OutboxOf(transferId, "AccountCreditFailed"));
        Assert.Equal(1, await OutboxOf(transferId, "RefundRequested"));
        Assert.Equal(1, await OutboxOf(transferId, "AccountRefunded"));
        Assert.Equal(0, await OutboxOf(transferId, "AccountCredited"));
    }

    [Fact]
    public async Task Message_already_processed_by_the_main_worker_is_skipped_when_it_shows_up_on_the_retry_topic()
    {
        var from = await stack.NewAccountAsync(100m);
        var to = await stack.NewAccountAsync(0m);
        var original = new TransferRequested { CorrelationId = Guid.NewGuid(), FromAccountId = from, ToAccountId = to, Amount = 30m };
        var bytes = EventSerializer.Serialize(original);
        var key = from.ToString("D");

        // 1. The main worker processes it normally.
        await stack.ProduceAsync(Topics.TransferRequested, key, bytes, original.EventType);
        await InfraFixture.PollAsync(() => stack.BalanceAsync(to), b => b == 30m, what: "first run credited");
        Assert.Equal(1, await Count("SELECT count(*) FROM processed_messages WHERE event_id = @e AND consumer_group = @g", ("e", original.EventId), ("g", DebitGroup)));

        // 2. A duplicate copy (at-least-once between producing the copy and committing, ADR 0004 section 4) lands on .retry,
        //    followed by a sentinel that only the retry worker will see.
        Dictionary<string, string> RetryHeaders() => new()
        {
            [MessageHeaders.EventType] = original.EventType,
            [MessageHeaders.OriginalTopic] = Topics.TransferRequested,
            [MessageHeaders.OriginalPartition] = "0",
            [MessageHeaders.OriginalOffset] = "0",
            [MessageHeaders.ConsumerGroup] = DebitGroup,
            [MessageHeaders.RetryCount] = "1",
            [MessageHeaders.RetryNotBefore] = DateTimeOffset.UtcNow.AddSeconds(-1).ToUnixTimeMilliseconds().ToString(),
            [MessageHeaders.ErrorType] = "System.InvalidOperationException",
            [MessageHeaders.Error] = "simulated",
        };
        var retryTopic = Topics.RetryOf(Topics.TransferRequested);
        await stack.ProduceRawAsync(retryTopic, key, bytes, RetryHeaders());
        var sentinel = new TransferRequested { CorrelationId = Guid.NewGuid(), FromAccountId = from, ToAccountId = to, Amount = 1m };
        await stack.ProduceRawAsync(retryTopic, key, EventSerializer.Serialize(sentinel), RetryHeaders());

        // The sentinel is processed by the retry worker, and its inbox row is under the MAIN group, not the "-retry" group.
        await InfraFixture.PollAsync(() => Count("SELECT count(*) FROM processed_messages WHERE event_id = @e AND consumer_group = @g",
            ("e", sentinel.EventId), ("g", DebitGroup)), n => n == 1, TimeSpan.FromSeconds(60), "sentinel handled by retry worker");
        await InfraFixture.PollAsync(() => stack.BalanceAsync(to), b => b == 31m, what: "sentinel credited");

        // The duplicate had no second effect.
        Assert.Equal(69m, await stack.BalanceAsync(from)); // 100 - 30 - 1, not 100 - 60 - 1
        Assert.Equal(1, await Ledger(original.CorrelationId, "DEBIT"));
        Assert.Equal(1, await Count("SELECT count(*) FROM processed_messages WHERE event_id = @e", ("e", original.EventId)));
        Assert.Equal(0, await Count("SELECT count(*) FROM processed_messages WHERE consumer_group LIKE '%-retry'"));
        Assert.Equal(1, await OutboxOf(original.CorrelationId, "AccountDebited"));
    }

    [Fact]
    public async Task Dlq_replay_after_the_failure_is_removed_completes_the_transfer_and_replaying_twice_has_no_double_effect()
    {
        var carol = DemoAccounts.Carol;
        await stack.StartAccountServiceAsync(failCreditForAccountId: carol);
        try
        {
            var from = await stack.NewAccountAsync(100m);
            var carolBefore = await stack.BalanceAsync(carol);

            var transferId = await stack.PostTransferAsync(from, carol, 40m);

            // Permanent failure: in-place attempts, retry rounds, then the DLQ. The money is debited, the credit never happens.
            var dlq = stack.ReadRaw(Topics.DlqOf(Topics.CreditRequested), m => m.Any(x => x.Key == carol.ToString("D")), TimeSpan.FromSeconds(60));
            var dead = Assert.Single(dlq, m => m.Key == carol.ToString("D"));
            Assert.Equal("3", dead.Header(MessageHeaders.RetryCount));
            Assert.Contains("InvalidOperationException", dead.Header(MessageHeaders.ErrorType));
            Assert.Equal("DEBITED", (await stack.WaitForStatusAsync(transferId, "DEBITED")).GetProperty("status").GetString());
            Assert.Equal(60m, await stack.BalanceAsync(from));
            Assert.Equal(carolBefore, await stack.BalanceAsync(carol));
            Assert.Equal(0, await Ledger(transferId, "CREDIT"));

            // Fix the cause (restart without the flag), then replay.
            await stack.StartAccountServiceAsync(failCreditForAccountId: null);

            var list = await RunReplayToolAsync("list", Topics.CreditRequested);
            Assert.Contains(carol.ToString("D"), list);

            var first = await RunReplayToolAsync("replay", Topics.CreditRequested, "--all");
            Assert.Contains("Replayed 1 message(s)", first);
            await stack.WaitForStatusAsync(transferId, "COMPLETED");
            Assert.Equal(carolBefore + 40m, await stack.BalanceAsync(carol));
            Assert.Equal(60m, await stack.BalanceAsync(from));
            Assert.Equal(1, await Ledger(transferId, "CREDIT"));

            // Replay again: --all has nothing left; an explicit --offset 0 re-sends the same bytes (same eventId).
            Assert.Contains("Nothing to replay", await RunReplayToolAsync("replay", Topics.CreditRequested, "--all"));
            Assert.Contains("Replayed", await RunReplayToolAsync("replay", Topics.CreditRequested, "--offset", "0"));

            // A sentinel to the same destination key is handled after the re-sent duplicate (same key, same partition).
            var sentinelId = await stack.PostTransferAsync(from, carol, 1m);
            await stack.WaitForStatusAsync(sentinelId, "COMPLETED");

            Assert.Equal(carolBefore + 41m, await stack.BalanceAsync(carol)); // the duplicate credited nothing
            Assert.Equal(59m, await stack.BalanceAsync(from));
            Assert.Equal(1, await Ledger(transferId, "CREDIT"));
            Assert.Equal(1, await Ledger(transferId, "DEBIT"));
            Assert.Equal(1, await OutboxOf(transferId, "AccountCredited"));
            Assert.Equal(1, await Count("SELECT count(*) FROM processed_messages WHERE event_id = @e AND consumer_group = @g",
                ("e", Guid.Parse(JsonId(dead.Value))), ("g", ConsumerGroups.For(Topics.CreditRequested))));
            // The replayed message left the original headers behind: no x-* header on the topic copy is needed to be processed.
        }
        finally
        {
            await stack.StartAccountServiceAsync(failCreditForAccountId: null);
        }
    }

    private static string JsonId(byte[] payload)
    {
        using var doc = System.Text.Json.JsonDocument.Parse(payload);
        return doc.RootElement.GetProperty("eventId").GetString()!;
    }

    private async Task<string> RunReplayToolAsync(params string[] args)
    {
        var root = AppContext.BaseDirectory;
        while (root is not null && !File.Exists(Path.Combine(root, "TransferMoney.slnx")))
        {
            root = Path.GetDirectoryName(root);
        }

        Assert.NotNull(root);
        var psi = new ProcessStartInfo("dotnet")
        {
            WorkingDirectory = root,
            RedirectStandardOutput = true,
            RedirectStandardError = true,
        };
        foreach (var a in new[] { "run", "--project", "tools/DlqReplay", "--" }.Concat(args))
        {
            psi.ArgumentList.Add(a);
        }

        psi.Environment["Kafka__BootstrapServers"] = stack.Bootstrap;
        using var p = Process.Start(psi)!;
        var stdout = p.StandardOutput.ReadToEndAsync();
        var stderr = p.StandardError.ReadToEndAsync();
        using var cts = new CancellationTokenSource(TimeSpan.FromMinutes(3));
        await p.WaitForExitAsync(cts.Token);
        var output = await stdout + await stderr;
        Assert.True(p.ExitCode == 0, $"DlqReplay {string.Join(' ', args)} exited with {p.ExitCode}:\n{output}");
        return output;
    }
}
