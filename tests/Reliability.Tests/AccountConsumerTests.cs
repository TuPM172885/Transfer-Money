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
    public async Task Credit_to_a_locked_account_leaves_one_processed_row_and_no_credit()
    {
        var from = await Stack.NewAccountAsync(100m);
        var evt = NewRequest(from, DemoAccounts.Dave, 25m); // Dave is LOCKED: the debit works, the credit cannot

        await SendAsync(evt);
        await WaitProcessedAsync(evt.EventId, DebitGroup);
        var credit = Assert.Single(await OutboxRowsAsync(evt.CorrelationId, "CreditRequested"));
        await WaitProcessedAsync(credit.EventId, CreditGroup);

        Assert.Equal(1, await ProcessedAsync(credit.EventId));
        Assert.Equal(75m, await Stack.BalanceAsync(from));
        Assert.Equal(300m, await Stack.BalanceAsync(DemoAccounts.Dave));
        Assert.Equal(1, await LedgerAsync(evt.CorrelationId, "DEBIT"));
        Assert.Equal(0, await LedgerAsync(evt.CorrelationId, "CREDIT"));
        Assert.Empty(await OutboxRowsAsync(evt.CorrelationId, "AccountCredited"));
    }

    [Fact]
    public async Task Invalid_credit_request_leaves_one_processed_row()
    {
        var from = await Stack.NewAccountAsync(0m);
        var to = await Stack.NewAccountAsync(5m);
        var evt = new CreditRequested { CorrelationId = Guid.NewGuid(), FromAccountId = from, ToAccountId = to, Amount = -10m };

        await Stack.ProduceAsync(Topics.CreditRequested, to.ToString("D"), EventSerializer.Serialize(evt), evt.EventType);
        await WaitProcessedAsync(evt.EventId, CreditGroup);

        Assert.Equal(1, await ProcessedAsync(evt.EventId));
        Assert.Equal(5m, await Stack.BalanceAsync(to));
        Assert.Equal(0, await LedgerAsync(evt.CorrelationId, "CREDIT"));
    }
}
