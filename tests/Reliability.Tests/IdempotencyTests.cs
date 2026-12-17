using TransferMoney.Shared.Contracts;

namespace TransferMoney.Reliability.Tests;

/// <summary>Duplicate delivery of TransferRequested through real Kafka: money must move once.</summary>
[Trait("Category", "EndToEnd")]
public class IdempotencyTests(StackFixture stack) : AccountFlowTestBase(stack), IClassFixture<StackFixture>
{
    [Fact]
    public async Task Same_bytes_delivered_twice_debit_once_and_leave_one_processed_row()
    {
        var from = await Stack.NewAccountAsync(100m);
        var to = await Stack.NewAccountAsync(0m);
        var evt = NewRequest(from, to, 30m);
        var bytes = EventSerializer.Serialize(evt);
        var key = from.ToString("D");

        // Exactly the same bytes (same eventId) twice, then a sentinel with the same key. Same key = same partition = in order,
        // so once the sentinel is processed the duplicate has certainly been consumed too.
        await Stack.ProduceAsync(Topics.TransferRequested, key, bytes, evt.EventType);
        await Stack.ProduceAsync(Topics.TransferRequested, key, bytes, evt.EventType);
        var sentinel = NewRequest(from, to, 1m);
        await SendAsync(sentinel);
        await WaitProcessedAsync(sentinel.EventId, DebitGroup);
        await InfraFixture.PollAsync(() => Stack.BalanceAsync(to), b => b == 31m, what: "both credits applied");

        Assert.Equal(69m, await Stack.BalanceAsync(from)); // 100 - 30 - 1, not 100 - 60 - 1
        Assert.Equal(1, await ProcessedAsync(evt.EventId));
        Assert.Equal(1, await LedgerAsync(evt.CorrelationId, "DEBIT"));
        Assert.Single(await OutboxRowsAsync(evt.CorrelationId, "AccountDebited"));
        Assert.Single(await OutboxRowsAsync(evt.CorrelationId, "CreditRequested"));
    }

    [Fact]
    public async Task New_eventId_for_the_same_transfer_hits_the_ledger_guard_and_changes_nothing()
    {
        var from = await Stack.NewAccountAsync(100m);
        var to = await Stack.NewAccountAsync(0m);
        var original = NewRequest(from, to, 30m);

        await SendAsync(original);
        await WaitProcessedAsync(original.EventId, DebitGroup);
        await InfraFixture.PollAsync(() => Stack.BalanceAsync(to), b => b == 30m, what: "first transfer credited");
        var outboxBefore = await OutboxAsync();
        var processedBefore = await CountAsync("SELECT count(*) FROM processed_messages");

        // Same transferId (correlationId), different eventId: the inbox cannot recognise it, the ledger unique index must.
        var replay = original with { EventId = Guid.NewGuid() };
        await SendAsync(replay);
        var sentinel = NewRequest(from, to, 1m); // same key -> processed after the replay
        await SendAsync(sentinel);
        await WaitProcessedAsync(sentinel.EventId, DebitGroup);
        await InfraFixture.PollAsync(() => Stack.BalanceAsync(to), b => b == 31m, what: "sentinel credited");

        Assert.Equal(69m, await Stack.BalanceAsync(from)); // only original (30) and sentinel (1) were debited
        Assert.Equal(1, await LedgerAsync(original.CorrelationId, "DEBIT"));
        // The guard rolls the whole transaction back: no processed row for the replay and no new outbox rows for it.
        Assert.Equal(0, await ProcessedAsync(replay.EventId));
        Assert.Equal(1, await ProcessedAsync(original.EventId));
        Assert.Single(await OutboxRowsAsync(original.CorrelationId, "AccountDebited"));
        Assert.Single(await OutboxRowsAsync(original.CorrelationId, "CreditRequested"));
        // Everything new since "before" belongs to the sentinel: AccountDebited + CreditRequested + AccountCredited (3 rows), 1 + 1 processed rows (debit + credit).
        Assert.Equal(outboxBefore + 3, await OutboxAsync());
        Assert.Equal(processedBefore + 2, await CountAsync("SELECT count(*) FROM processed_messages"));
    }
}
