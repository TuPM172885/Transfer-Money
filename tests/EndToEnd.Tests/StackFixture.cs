using System.Net.Http.Json;
using System.Text.Json;
using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.AspNetCore.Hosting;
using Testcontainers.Kafka;
using Testcontainers.PostgreSql;
using Testcontainers.Redis;
using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using StackExchange.Redis;
using Npgsql;
using TransferMoney.AccountService.Api;
using TransferMoney.AccountService.Data;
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

    // Fixed host port: `docker stop` + `docker start` (Redis outage tests) would otherwise hand out a new random port
    // and the services' connection string would point nowhere.
    private readonly int _redisPort = FreeTcpPort();
    private readonly RedisContainer _redis;

    private WebApplicationFactory<CreateTransferRequest>? _transferFactory;
    private WebApplicationFactory<AccountResponse>? _accountFactory;

    public StackFixture()
    {
        _redis = new RedisBuilder("redis:7-alpine").WithPortBinding(_redisPort, 6379).Build();
    }

    public string Bootstrap => _kafka.GetBootstrapAddress();
    public string RedisConnectionString => $"localhost:{_redisPort}";
    public string TransferCs { get; private set; } = null!;
    public IConnectionMultiplexer RedisMux { get; private set; } = null!;
    public IDatabase RedisDb => RedisMux.GetDatabase();

    public HttpClient Transfers { get; private set; } = null!;
    public HttpClient Accounts { get; private set; } = null!;

    public async Task InitializeAsync()
    {
        await Task.WhenAll(_kafka.StartAsync(), _postgres.StartAsync(), _redis.StartAsync());
        await CreateTopicsAsync();

        var pg = new Npgsql.NpgsqlConnectionStringBuilder(_postgres.GetConnectionString());
        pg.Database = "transfer_db";
        var transferCs = pg.ConnectionString;
        TransferCs = transferCs;
        pg.Database = "account_db";
        var accountCs = pg.ConnectionString;
        var bootstrap = _kafka.GetBootstrapAddress();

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

        RedisMux = await ConnectionMultiplexer.ConnectAsync(new ConfigurationOptions
        {
            EndPoints = { RedisConnectionString },
            AbortOnConnectFail = false,
        });

        // CreateClient starts the host: migrations, seed, Kafka consumers.
        Accounts = _accountFactory.CreateClient();
        Transfers = _transferFactory.CreateClient();

        await WaitForCacheAsync();
    }

    public async Task DisposeAsync()
    {
        Transfers?.Dispose();
        Accounts?.Dispose();
        if (_transferFactory is not null) await _transferFactory.DisposeAsync();
        if (_accountFactory is not null) await _accountFactory.DisposeAsync();
        await _kafka.DisposeAsync();
        await _postgres.DisposeAsync();
        RedisMux?.Dispose();
        await _redis.DisposeAsync();
    }

    /// <summary>
    /// The services' Redis multiplexers connect lazily at start and reconnect in the background after an outage
    /// (AbortOnConnectFail=false): meanwhile cache calls fail and silently fall back to the DB. Wait until a read really
    /// comes from the cache, so tests see the steady state.
    /// </summary>
    public async Task WaitForCacheAsync()
    {
        var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(30);
        while (DateTime.UtcNow < deadline)
        {
            var warm = await Accounts.GetAsync($"/api/accounts/{DemoAccounts.Carol}");
            if (warm.Headers.TryGetValues("X-Cache", out var v) && v.Contains("HIT"))
            {
                return;
            }

            await Task.Delay(200);
        }
    }

    private static int FreeTcpPort()
    {
        var l = new TcpListener(IPAddress.Loopback, 0);
        l.Start();
        var port = ((IPEndPoint)l.LocalEndpoint).Port;
        l.Stop();
        return port;
    }

    // ---- Redis outage simulation: stop/start the same container (same host port) ----

    public Task StopRedisAsync() => Docker("stop", "-t", "1");

    public async Task StartRedisAsync()
    {
        await Docker("start");
        // Wait until the container accepts commands again, then let the services' multiplexers reconnect.
        var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(30);
        while (DateTime.UtcNow < deadline)
        {
            try
            {
                using var probe = await ConnectionMultiplexer.ConnectAsync($"localhost:{_redisPort},connectTimeout=1000,abortConnect=false");
                if (probe.IsConnected && await probe.GetDatabase().PingAsync() < TimeSpan.FromSeconds(1))
                {
                    await WaitForCacheAsync();
                    return;
                }
            }
            catch (RedisException)
            {
            }

            await Task.Delay(300);
        }

        throw new TimeoutException("Redis did not come back");
    }

    private async Task Docker(params string[] args)
    {
        var psi = new ProcessStartInfo("docker") { RedirectStandardOutput = true, RedirectStandardError = true };
        foreach (var a in args)
        {
            psi.ArgumentList.Add(a);
        }

        psi.ArgumentList.Add(_redis.Id);
        using var p = Process.Start(psi)!;
        await p.WaitForExitAsync();
        Assert.True(p.ExitCode == 0, $"docker {args[0]} failed: {await p.StandardError.ReadToEndAsync()}");
    }

    public async Task<long> TransferCountAsync(Guid? from = null)
    {
        await using var conn = new NpgsqlConnection(TransferCs);
        await conn.OpenAsync();
        await using var cmd = new NpgsqlCommand(from is null ? "select count(*) from transfers" : "select count(*) from transfers where from_account_id = @f", conn);
        if (from is { } f)
        {
            cmd.Parameters.AddWithValue("f", f);
        }

        return Convert.ToInt64(await cmd.ExecuteScalarAsync());
    }

    public async Task<Guid> NewAccountAsync(decimal balance, string owner = "qa")
    {
        var response = await Accounts.PostAsJsonAsync("/api/accounts", new { ownerName = owner, initialBalance = balance });
        Assert.True(response.IsSuccessStatusCode, await response.Content.ReadAsStringAsync());
        return (await response.Content.ReadFromJsonAsync<JsonElement>()).GetProperty("id").GetGuid();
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
        // The Transfer Service's Redis multiplexer connects in the background (at start and after a Redis restart) and
        // POST fails closed with 503 until then. Retrying with the SAME Idempotency-Key is safe: that is the point of it.
        var body0 = new { fromAccountId = from, toAccountId = to, amount };
        var key = Guid.NewGuid().ToString();
        var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(30);
        var response = await Transfers.PostTransferAsync(body0, key);
        while (response.StatusCode == System.Net.HttpStatusCode.ServiceUnavailable && DateTime.UtcNow < deadline)
        {
            await Task.Delay(200);
            response = await Transfers.PostTransferAsync(body0, key);
        }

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

public static class TransferHttpExtensions
{
    /// <summary>POST /api/transfers with a fresh Idempotency-Key (or <paramref name="key"/>; null = header omitted when <paramref name="omitKey"/>).</summary>
    public static Task<HttpResponseMessage> PostTransferAsync(this HttpClient client, object body, string? key = null, bool omitKey = false)
    {
        var request = new HttpRequestMessage(HttpMethod.Post, "/api/transfers") { Content = System.Net.Http.Json.JsonContent.Create(body) };
        if (!omitKey)
        {
            request.Headers.Add("Idempotency-Key", key ?? Guid.NewGuid().ToString());
        }

        return client.SendAsync(request);
    }
}
