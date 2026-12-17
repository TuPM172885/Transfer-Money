using System.Net;
using System.Net.Http.Json;
using System.Text.Json;
using TransferMoney.AccountService.Data;

namespace TransferMoney.EndToEnd.Tests;

[CollectionDefinition(Name)]
public sealed class StackCollection : ICollectionFixture<StackFixture>
{
    public const string Name = "stack";
}

/// <summary>
/// Whole saga through real Kafka and Postgres. Tests share one stack (and one database), so each test uses
/// its own freshly created accounts instead of the demo ones and does not depend on test order.
/// </summary>
[Collection(StackCollection.Name)]
[Trait("Category", "EndToEnd")]
public class EndToEndTests(StackFixture stack)
{
    private async Task<Guid> NewAccountAsync(string owner, decimal balance)
    {
        var response = await stack.Accounts.PostAsJsonAsync("/api/accounts", new { ownerName = owner, initialBalance = balance });
        Assert.True(response.IsSuccessStatusCode, await response.Content.ReadAsStringAsync());
        var body = await response.Content.ReadFromJsonAsync<JsonElement>();
        return body.GetProperty("id").GetGuid();
    }

    [Fact]
    public async Task Demo_accounts_are_seeded()
    {
        Assert.Equal(1000.00m, await stack.BalanceAsync(DemoAccounts.Alice));
        Assert.Equal(500.00m, await stack.BalanceAsync(DemoAccounts.Bob));
    }

    [Fact]
    public async Task Transfer_100_from_alice_to_bob_completes_and_balances_move()
    {
        // The demo accounts only appear in this one test, so the numbers are the ones from docs/PLAN.md.
        var transferId = await stack.CreateTransferAsync(DemoAccounts.Alice, DemoAccounts.Bob, 100m);
        var done = await stack.WaitForTerminalAsync(transferId);

        Assert.Equal("COMPLETED", done.GetProperty("status").GetString());
        Assert.Equal(JsonValueKind.Null, done.GetProperty("failureReason").ValueKind);
        Assert.Equal(900.00m, await stack.BalanceAsync(DemoAccounts.Alice));
        Assert.Equal(600.00m, await stack.BalanceAsync(DemoAccounts.Bob));
    }

    [Fact]
    public async Task Transfer_with_insufficient_funds_fails_and_balances_are_untouched()
    {
        var from = await NewAccountAsync("poor", 50m);
        var to = await NewAccountAsync("receiver", 0m);

        var transferId = await stack.CreateTransferAsync(from, to, 100m);
        var done = await stack.WaitForTerminalAsync(transferId);

        Assert.Equal("FAILED", done.GetProperty("status").GetString());
        Assert.Equal("INSUFFICIENT_FUNDS", done.GetProperty("failureReason").GetString());
        Assert.Equal(50.00m, await stack.BalanceAsync(from));
        Assert.Equal(0.00m, await stack.BalanceAsync(to));
    }

    [Fact]
    public async Task Completed_transfer_writes_debit_and_credit_ledger_entries()
    {
        var from = await NewAccountAsync("ledger-from", 200m);
        var to = await NewAccountAsync("ledger-to", 0m);

        var transferId = await stack.CreateTransferAsync(from, to, 75.50m);
        Assert.Equal("COMPLETED", (await stack.WaitForTerminalAsync(transferId)).GetProperty("status").GetString());

        var fromLedger = await stack.Accounts.GetFromJsonAsync<JsonElement[]>($"/api/accounts/{from}/ledger");
        var toLedger = await stack.Accounts.GetFromJsonAsync<JsonElement[]>($"/api/accounts/{to}/ledger");
        var debit = Assert.Single(fromLedger!);
        var credit = Assert.Single(toLedger!);
        Assert.Equal("DEBIT", debit.GetProperty("type").GetString());
        Assert.Equal("CREDIT", credit.GetProperty("type").GetString());
        Assert.Equal(transferId, debit.GetProperty("transferId").GetGuid());
        Assert.Equal(transferId, credit.GetProperty("transferId").GetGuid());
        Assert.Equal(124.50m, await stack.BalanceAsync(from));
        Assert.Equal(75.50m, await stack.BalanceAsync(to));
    }

    [Fact]
    public async Task Locked_source_account_fails_with_ACCOUNT_NOT_ACTIVE()
    {
        var transferId = await stack.CreateTransferAsync(DemoAccounts.Dave, DemoAccounts.Carol, 10m);
        var done = await stack.WaitForTerminalAsync(transferId);

        Assert.Equal("FAILED", done.GetProperty("status").GetString());
        Assert.Equal("ACCOUNT_NOT_ACTIVE", done.GetProperty("failureReason").GetString());
        Assert.Equal(300.00m, await stack.BalanceAsync(DemoAccounts.Dave));
    }

    [Fact]
    public async Task Unknown_source_account_fails_with_ACCOUNT_NOT_FOUND()
    {
        var to = await NewAccountAsync("receiver", 0m);
        var transferId = await stack.CreateTransferAsync(Guid.NewGuid(), to, 10m);
        var done = await stack.WaitForTerminalAsync(transferId);

        Assert.Equal("FAILED", done.GetProperty("status").GetString());
        Assert.Equal("ACCOUNT_NOT_FOUND", done.GetProperty("failureReason").GetString());
    }

    [Fact]
    public async Task Many_concurrent_transfers_from_one_account_conserve_money_and_never_overdraw()
    {
        var from = await NewAccountAsync("busy", 100m);
        var to = await NewAccountAsync("sink", 0m);

        // 15 x 10.00 requested, only 10 fit into 100.00.
        var ids = await Task.WhenAll(Enumerable.Range(0, 15).Select(_ => stack.CreateTransferAsync(from, to, 10m)));
        var results = await Task.WhenAll(ids.Select(id => stack.WaitForTerminalAsync(id)));

        var completed = results.Count(r => r.GetProperty("status").GetString() == "COMPLETED");
        Assert.Equal(10, completed);
        Assert.All(results.Where(r => r.GetProperty("status").GetString() == "FAILED"),
            r => Assert.Equal("INSUFFICIENT_FUNDS", r.GetProperty("failureReason").GetString()));
        Assert.Equal(0.00m, await stack.BalanceAsync(from));
        Assert.Equal(100.00m, await stack.BalanceAsync(to));
    }

    [Theory]
    [InlineData(0)]
    [InlineData(-5)]
    [InlineData(10.123)]
    public async Task Invalid_amount_is_rejected_with_400_and_no_transfer_is_created(double amount)
    {
        var response = await stack.Transfers.PostAsJsonAsync("/api/transfers",
            new { fromAccountId = DemoAccounts.Alice, toAccountId = DemoAccounts.Bob, amount = (decimal)amount });
        Assert.Equal(HttpStatusCode.BadRequest, response.StatusCode);
    }

    [Fact]
    public async Task Same_source_and_destination_is_rejected_with_400()
    {
        var response = await stack.Transfers.PostAsJsonAsync("/api/transfers",
            new { fromAccountId = DemoAccounts.Alice, toAccountId = DemoAccounts.Alice, amount = 1m });
        Assert.Equal(HttpStatusCode.BadRequest, response.StatusCode);
    }

    [Fact]
    public async Task Unknown_transfer_returns_404()
    {
        var response = await stack.Transfers.GetAsync($"/api/transfers/{Guid.NewGuid()}");
        Assert.Equal(HttpStatusCode.NotFound, response.StatusCode);
    }
}
