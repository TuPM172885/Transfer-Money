using System.Net.Http.Json;
using System.Text.Json;
using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.AspNetCore.Hosting;
using Testcontainers.Kafka;
using Testcontainers.PostgreSql;
using TransferMoney.AccountService.Api;
using TransferMoney.Shared.Contracts;
using TransferMoney.TransferService.Api;

namespace TransferMoney.EndToEnd.Tests;

/// <summary>
/// Real Kafka + Postgres (Testcontainers) with TransferService and AccountService running in-process.
/// </summary>
/// <remarks>
/// Both services use top-level statements, so their <c>Program</c> class is internal and cannot be named from
/// here. <see cref="WebApplicationFactory{TEntryPoint}"/> only needs any type of the assembly to find the entry
/// point, so a public type of each service is used instead (no change to src/ needed).
/// </remarks>
public sealed class StackFixture : IAsyncLifetime
{
    private readonly KafkaContainer _kafka = new KafkaBuilder("apache/kafka:4.1.1").Build();
    private readonly PostgreSqlContainer _postgres = new PostgreSqlBuilder("postgres:17").Build();

    private WebApplicationFactory<CreateTransferRequest>? _transferFactory;
    private WebApplicationFactory<AccountResponse>? _accountFactory;

    public HttpClient Transfers { get; private set; } = null!;
    public HttpClient Accounts { get; private set; } = null!;

    public async Task InitializeAsync()
    {
        await Task.WhenAll(_kafka.StartAsync(), _postgres.StartAsync());
        await CreateTopicsAsync();

        var pg = new Npgsql.NpgsqlConnectionStringBuilder(_postgres.GetConnectionString());
        pg.Database = "transfer_db";
        var transferCs = pg.ConnectionString;
        pg.Database = "account_db";
        var accountCs = pg.ConnectionString;
        var bootstrap = _kafka.GetBootstrapAddress();

        _accountFactory = new WebApplicationFactory<AccountResponse>().WithWebHostBuilder(b =>
        {
            b.UseSetting("ConnectionStrings:Postgres", accountCs);
            b.UseSetting("Kafka:BootstrapServers", bootstrap);
        });
        _transferFactory = new WebApplicationFactory<CreateTransferRequest>().WithWebHostBuilder(b =>
        {
            b.UseSetting("ConnectionStrings:Postgres", transferCs);
            b.UseSetting("Kafka:BootstrapServers", bootstrap);
        });

        // CreateClient starts the host: migrations, seed, Kafka consumers.
        Accounts = _accountFactory.CreateClient();
        Transfers = _transferFactory.CreateClient();
    }

    public async Task DisposeAsync()
    {
        Transfers?.Dispose();
        Accounts?.Dispose();
        if (_transferFactory is not null) await _transferFactory.DisposeAsync();
        if (_accountFactory is not null) await _accountFactory.DisposeAsync();
        await _kafka.DisposeAsync();
        await _postgres.DisposeAsync();
    }

    private async Task CreateTopicsAsync()
    {
        using var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = _kafka.GetBootstrapAddress() }).Build();
        await admin.CreateTopicsAsync(Topics.All.Select(t => new TopicSpecification
        {
            Name = t.Name,
            NumPartitions = t.Partitions,
            ReplicationFactor = 1,
        }));
    }

    // ---- helpers used by the tests ----

    public async Task<decimal> BalanceAsync(Guid accountId)
    {
        var json = await Accounts.GetFromJsonAsync<JsonElement>($"/api/accounts/{accountId}");
        return json.GetProperty("balance").GetDecimal();
    }

    public async Task<Guid> CreateTransferAsync(Guid from, Guid to, decimal amount)
    {
        var response = await Transfers.PostAsJsonAsync("/api/transfers", new { fromAccountId = from, toAccountId = to, amount });
        Assert.Equal(System.Net.HttpStatusCode.Accepted, response.StatusCode);
        var body = await response.Content.ReadFromJsonAsync<JsonElement>();
        Assert.Equal("PENDING", body.GetProperty("status").GetString());
        return body.GetProperty("transferId").GetGuid();
    }

    /// <summary>Polls GET /api/transfers/{id} until its status is terminal (COMPLETED or FAILED) or the timeout expires.</summary>
    public async Task<JsonElement> WaitForTerminalAsync(Guid transferId, TimeSpan? timeout = null)
    {
        var deadline = DateTime.UtcNow + (timeout ?? TimeSpan.FromSeconds(60));
        JsonElement last = default;
        while (DateTime.UtcNow < deadline)
        {
            last = await Transfers.GetFromJsonAsync<JsonElement>($"/api/transfers/{transferId}");
            if (last.GetProperty("status").GetString() is "COMPLETED" or "FAILED")
            {
                return last;
            }
            await Task.Delay(250);
        }
        throw new TimeoutException($"Transfer {transferId} did not finish in time. Last: {last}");
    }
}
