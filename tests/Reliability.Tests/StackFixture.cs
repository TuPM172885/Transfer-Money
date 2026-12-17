using System.Diagnostics;
using System.Net.Http.Json;
using System.Text.Json;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Mvc.Testing;
using TransferMoney.AccountService.Api;
using TransferMoney.TransferService.Api;

namespace TransferMoney.Reliability.Tests;

/// <summary>
/// <see cref="InfraFixture"/> plus Transfer Service and Account Service running in-process against it.
/// Both services use top-level statements, so a public type of each assembly is used for WebApplicationFactory.
/// </summary>
public sealed class StackFixture : InfraFixture
{
    private WebApplicationFactory<CreateTransferRequest>? _transferFactory;
    private WebApplicationFactory<AccountResponse>? _accountFactory;

    public HttpClient Transfers { get; private set; } = null!;
    public HttpClient Accounts { get; private set; } = null!;
    public string TransferCs { get; private set; } = null!;
    public string AccountCs { get; private set; } = null!;

    public override async Task InitializeAsync()
    {
        await base.InitializeAsync();

        TransferCs = ConnectionString("transfer_db");
        AccountCs = ConnectionString("account_db");
        var bootstrap = Bootstrap;
        var transferCs = TransferCs;
        var accountCs = AccountCs;

        _accountFactory = new WebApplicationFactory<AccountResponse>().WithWebHostBuilder(b =>
        {
            b.UseSetting("ConnectionStrings:Postgres", accountCs);
            b.UseSetting("Kafka:BootstrapServers", bootstrap);
            b.UseSetting("ConnectionStrings:Redis", RedisConnectionString);
        });
        _transferFactory = new WebApplicationFactory<CreateTransferRequest>().WithWebHostBuilder(b =>
        {
            b.UseSetting("ConnectionStrings:Postgres", transferCs);
            b.UseSetting("Kafka:BootstrapServers", bootstrap);
            b.UseSetting("ConnectionStrings:Redis", RedisConnectionString);
        });

        // CreateClient starts the host: migrations, seed, Kafka consumers, outbox publisher.
        Accounts = _accountFactory.CreateClient();
        Transfers = _transferFactory.CreateClient();
    }

    public override async Task DisposeAsync()
    {
        Transfers?.Dispose();
        Accounts?.Dispose();
        if (_transferFactory is not null) await _transferFactory.DisposeAsync();
        if (_accountFactory is not null) await _accountFactory.DisposeAsync();
        await base.DisposeAsync();
    }

    // ---- Kafka outage simulation: `docker pause` freezes every process of the broker (network stays "open") ----

    public Task PauseKafkaAsync() => Docker("pause");

    public Task UnpauseKafkaAsync() => Docker("unpause");

    private async Task Docker(string verb)
    {
        using var p = Process.Start(new ProcessStartInfo("docker", [verb, Kafka.Id])
        {
            RedirectStandardOutput = true,
            RedirectStandardError = true,
        })!;
        await p.WaitForExitAsync();
        Assert.True(p.ExitCode == 0, $"docker {verb} failed: {await p.StandardError.ReadToEndAsync()}");
    }

    // ---- helpers ----

    public async Task<Guid> NewAccountAsync(decimal balance, string owner = "qa")
    {
        var response = await Accounts.PostAsJsonAsync("/api/accounts", new { ownerName = owner, initialBalance = balance });
        Assert.True(response.IsSuccessStatusCode, await response.Content.ReadAsStringAsync());
        var body = await response.Content.ReadFromJsonAsync<JsonElement>();
        return body.GetProperty("id").GetGuid();
    }

    public async Task<decimal> BalanceAsync(Guid accountId)
    {
        var json = await Accounts.GetFromJsonAsync<JsonElement>($"/api/accounts/{accountId}");
        return json.GetProperty("balance").GetDecimal();
    }

    public async Task<HttpResponseMessage> PostTransferAsync(Guid from, Guid to, decimal amount) =>
        await Transfers.PostTransferAsync(new { fromAccountId = from, toAccountId = to, amount });

    public async Task<JsonElement> GetTransferAsync(Guid id) => await Transfers.GetFromJsonAsync<JsonElement>($"/api/transfers/{id}");

    public async Task<JsonElement> WaitForStatusAsync(Guid transferId, string status, TimeSpan? timeout = null)
    {
        var last = await PollAsync(() => GetTransferAsync(transferId),
            t => t.GetProperty("status").GetString() == status, timeout, $"transfer {transferId} -> {status}");
        return last;
    }
}
