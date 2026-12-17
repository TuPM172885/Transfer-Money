using Npgsql;
using TransferMoney.AccountService.Consumers;
using TransferMoney.AccountService.Data;
using TransferMoney.Shared.Contracts;

namespace TransferMoney.Reliability.Tests;

/// <summary>Shared helpers for tests that feed Account Service through Kafka and look into account_db.</summary>
public abstract class AccountFlowTestBase(StackFixture stack)
{
    protected StackFixture Stack { get; } = stack;

    protected static readonly string DebitGroup = ConsumerGroups.For(Topics.TransferRequested);
    protected static readonly string CreditGroup = ConsumerGroups.For(Topics.CreditRequested);

    protected Task<long> CountAsync(string sql, params (string, object)[] args) => InfraFixture.ScalarAsync(Stack.AccountCs, sql, args);

    protected Task<long> ProcessedAsync(Guid eventId, string? group = null) => group is null
        ? CountAsync("SELECT count(*) FROM processed_messages WHERE event_id = @e", ("e", eventId))
        : CountAsync("SELECT count(*) FROM processed_messages WHERE event_id = @e AND consumer_group = @g", ("e", eventId), ("g", group));

    protected Task<long> LedgerAsync(Guid transferId, string type) =>
        CountAsync("SELECT count(*) FROM ledger_entries WHERE transfer_id = @t AND type = @ty", ("t", transferId), ("ty", type));

    protected Task<long> OutboxAsync() => CountAsync("SELECT count(*) FROM outbox_messages");

    protected async Task WaitProcessedAsync(Guid eventId, string group) =>
        await InfraFixture.PollAsync(() => ProcessedAsync(eventId, group), n => n >= 1, TimeSpan.FromSeconds(60), $"{group} processed {eventId}");

    protected static TransferRequested NewRequest(Guid from, Guid to, decimal amount, Guid? transferId = null) => new()
    {
        CorrelationId = transferId ?? Guid.NewGuid(),
        FromAccountId = from,
        ToAccountId = to,
        Amount = amount,
    };

    /// <summary>Produces the request to transfer.requested (key = fromAccountId, like Transfer Service).</summary>
    protected Task SendAsync(TransferRequested evt) =>
        Stack.ProduceAsync(Topics.TransferRequested, evt.FromAccountId.ToString("D"), EventSerializer.Serialize(evt), evt.EventType);

    /// <summary>Reads (event_id, payload text) of an outbox row of account_db: the event Account Service wrote for a transfer.</summary>
    protected async Task<(Guid EventId, string Payload)[]> OutboxRowsAsync(Guid transferId, string eventType)
    {
        await using var conn = new NpgsqlConnection(Stack.AccountCs);
        await conn.OpenAsync();
        await using var cmd = new NpgsqlCommand(
            "SELECT event_id, convert_from(payload, 'UTF8') FROM outbox_messages WHERE event_type = @t AND convert_from(payload, 'UTF8') LIKE @p",
            conn);
        cmd.Parameters.AddWithValue("t", eventType);
        cmd.Parameters.AddWithValue("p", $"%{transferId:D}%");
        var rows = new List<(Guid, string)>();
        await using var reader = await cmd.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            rows.Add((reader.GetGuid(0), reader.GetString(1)));
        }

        return [.. rows];
    }
}

/// <summary>Every consumer branch of Account Service records exactly one processed_messages row for the event it handled.</summary>
[Trait("Category", "EndToEnd")]
public class AccountConsumerBranchTests(StackFixture stack) : AccountFlowTestBase(stack), IClassFixture<StackFixture>
{
    [Fact]
    public async Task Successful_debit_and_credit_each_leave_one_processed_row()
    {
        var from = await Stack.NewAccountAsync(100m);
        var to = await Stack.NewAccountAsync(0m);
        var evt = NewRequest(from, to, 40m);

        await SendAsync(evt);
        await WaitProcessedAsync(evt.EventId, DebitGroup);

        // The debit wrote CreditRequested to the outbox; once it is relayed and consumed, the credit group marks it.
        var credit = Assert.Single(await OutboxRowsAsync(evt.CorrelationId, "CreditRequested"));
        await WaitProcessedAsync(credit.EventId, CreditGroup);
        await InfraFixture.PollAsync(() => Stack.BalanceAsync(to), b => b == 40m, what: "credit applied");

        Assert.Equal(1, await ProcessedAsync(evt.EventId));
        Assert.Equal(1, await ProcessedAsync(credit.EventId));
        Assert.Equal(60m, await Stack.BalanceAsync(from));
        Assert.Equal(1, await LedgerAsync(evt.CorrelationId, "DEBIT"));
        Assert.Equal(1, await LedgerAsync(evt.CorrelationId, "CREDIT"));
    }

    [Fact]
    public async Task Insufficient_funds_leaves_one_processed_row_and_a_debit_failed_event()
    {
        var from = await Stack.NewAccountAsync(10m);
        var to = await Stack.NewAccountAsync(0m);
        var evt = NewRequest(from, to, 50m);

        await SendAsync(evt);
        await WaitProcessedAsync(evt.EventId, DebitGroup);

        Assert.Equal(1, await ProcessedAsync(evt.EventId));
        Assert.Equal(10m, await Stack.BalanceAsync(from));
        Assert.Equal(0, await LedgerAsync(evt.CorrelationId, "DEBIT"));
        var failed = Assert.Single(await OutboxRowsAsync(evt.CorrelationId, "AccountDebitFailed"));
        Assert.Contains("INSUFFICIENT_FUNDS", failed.Payload);
        Assert.Empty(await OutboxRowsAsync(evt.CorrelationId, "CreditRequested"));
    }

    [Theory]
    [InlineData(-5)]
    [InlineData(0)]
    [InlineData(1.234)]
    public async Task Invalid_amount_leaves_one_processed_row_and_never_touches_the_balance(double amount)
    {
        var from = await Stack.NewAccountAsync(100m);
        var to = await Stack.NewAccountAsync(0m);
        var evt = NewRequest(from, to, (decimal)amount);

        await SendAsync(evt);
        await WaitProcessedAsync(evt.EventId, DebitGroup);

        Assert.Equal(1, await ProcessedAsync(evt.EventId));
        Assert.Equal(100m, await Stack.BalanceAsync(from));
        Assert.Equal(0, await LedgerAsync(evt.CorrelationId, "DEBIT"));
        var failed = Assert.Single(await OutboxRowsAsync(evt.CorrelationId, "AccountDebitFailed"));
        Assert.Contains("INVALID_REQUEST", failed.Payload);
    }

    [Fact]
    public async Task Credit_to_a_locked_account_is_compensated_with_a_refund()
    {
        var from = await Stack.NewAccountAsync(100m);
        var evt = NewRequest(from, DemoAccounts.Dave, 25m); // Dave is LOCKED: the debit works, the credit cannot

        await SendAsync(evt);
        await WaitProcessedAsync(evt.EventId, DebitGroup);
        var credit = Assert.Single(await OutboxRowsAsync(evt.CorrelationId, "CreditRequested"));
        await WaitProcessedAsync(credit.EventId, CreditGroup);

        // Credit failed -> RefundRequested (outbox) -> refund consumer returns the money -> AccountRefunded.
        await InfraFixture.PollAsync(() => Stack.BalanceAsync(from), b => b == 100m, what: "source refunded");
        await InfraFixture.PollAsync(() => OutboxRowsAsync(evt.CorrelationId, "AccountRefunded"), r => r.Length >= 1, what: "AccountRefunded in outbox");

        Assert.Equal(1, await ProcessedAsync(credit.EventId));
        Assert.Equal(100m, await Stack.BalanceAsync(from));
        Assert.Equal(300m, await Stack.BalanceAsync(DemoAccounts.Dave));
        Assert.Equal(1, await LedgerAsync(evt.CorrelationId, "DEBIT"));
        Assert.Equal(1, await LedgerAsync(evt.CorrelationId, "REFUND"));
        Assert.Equal(0, await LedgerAsync(evt.CorrelationId, "CREDIT"));
        var creditFailed = Assert.Single(await OutboxRowsAsync(evt.CorrelationId, "AccountCreditFailed"));
        Assert.Contains("ACCOUNT_NOT_ACTIVE", creditFailed.Payload);
        var refundRequested = Assert.Single(await OutboxRowsAsync(evt.CorrelationId, "RefundRequested"));
        Assert.Contains("ACCOUNT_NOT_ACTIVE", refundRequested.Payload);
        var refunded = Assert.Single(await OutboxRowsAsync(evt.CorrelationId, "AccountRefunded"));
        Assert.Contains("ACCOUNT_NOT_ACTIVE", refunded.Payload);
        Assert.Empty(await OutboxRowsAsync(evt.CorrelationId, "AccountCredited"));
        Assert.Equal(1, await ProcessedAsync(refundRequested.EventId));
    }

    [Fact]
    public async Task Invalid_credit_request_goes_to_the_dlq_and_leaves_no_inbox_row()
    {
        var from = await Stack.NewAccountAsync(0m);
        var to = await Stack.NewAccountAsync(5m);
        var evt = new CreditRequested { CorrelationId = Guid.NewGuid(), FromAccountId = from, ToAccountId = to, Amount = -10m };

        await Stack.ProduceAsync(Topics.CreditRequested, to.ToString("D"), EventSerializer.Serialize(evt), evt.EventType);

        // PoisonMessageException: straight to the DLQ (x-retry-count 0), the handler's transaction (inbox mark) is rolled back.
        var dlq = Stack.ReadTopic(Topics.DlqOf(Topics.CreditRequested), m => m.Any(x => x.EventId == evt.EventId));
        var copy = Assert.Single(dlq, m => m.EventId == evt.EventId);
        Assert.Equal(to.ToString("D"), copy.Key);
        Assert.Equal(0, await ProcessedAsync(evt.EventId));
        Assert.Equal(0, await CountAsync("SELECT count(*) FROM processed_messages WHERE consumer_group = @g AND event_id = @e", ("g", CreditGroup), ("e", evt.EventId)));
        Assert.Equal(5m, await Stack.BalanceAsync(to));
        Assert.Equal(0, await LedgerAsync(evt.CorrelationId, "CREDIT"));
        Assert.Empty(await OutboxRowsAsync(evt.CorrelationId, "AccountCreditFailed"));
    }
}
