using System.Net.Http.Json;
using System.Text;
using System.Text.Json;
using Confluent.Kafka;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Mvc.Testing;
using TransferMoney.AccountService.Api;
using TransferMoney.TransferService.Api;

namespace TransferMoney.Reliability.Tests;

/// <summary>A message read back from a topic with all its headers (UTF-8 decoded, last value wins).</summary>
public sealed record RawMessage(string Key, byte[] Value, IReadOnlyDictionary<string, string> Headers, int Partition, long Offset, DateTime Timestamp)
{
    public string Header(string name) => Headers.TryGetValue(name, out var v) ? v : throw new KeyNotFoundException($"Header '{name}' missing. Present: {string.Join(", ", Headers.Keys)}");

    public long LongHeader(string name) => long.Parse(Header(name), System.Globalization.CultureInfo.InvariantCulture);
}

/// <summary>
/// Real Kafka + Postgres plus Transfer Service and Account Service in-process, with short retry delays
/// (InPlaceAttempts 2, three retry rounds of 1 s) so the whole retry path takes seconds.
/// Account Service can be restarted with or without the <c>Experiments:FailCreditForAccountId</c> failure.
/// </summary>
public sealed class RetryDlqFixture : InfraFixture
{
    public const int InPlaceAttempts = 2;
    public static readonly TimeSpan RetryDelay = TimeSpan.FromSeconds(1);
    public const int RetryRounds = 3;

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

        _transferFactory = new WebApplicationFactory<CreateTransferRequest>().WithWebHostBuilder(b =>
        {
            b.UseSetting("ConnectionStrings:Postgres", TransferCs);
            b.UseSetting("ConnectionStrings:Redis", RedisConnectionString);
            ApplyKafka(b);
        });
        Transfers = _transferFactory.CreateClient();
        await StartAccountServiceAsync(failCreditForAccountId: null);
    }

    /// <summary>(Re)starts Account Service on the same databases; <paramref name="failCreditForAccountId"/> sets the experiment flag.</summary>
    public async Task StartAccountServiceAsync(Guid? failCreditForAccountId)
    {
        await StopAccountServiceAsync();
        _accountFactory = new WebApplicationFactory<AccountResponse>().WithWebHostBuilder(b =>
        {
            b.UseSetting("ConnectionStrings:Postgres", AccountCs);
            b.UseSetting("ConnectionStrings:Redis", RedisConnectionString);
            ApplyKafka(b);
            if (failCreditForAccountId is { } id)
            {
                b.UseSetting("Experiments:FailCreditForAccountId", id.ToString("D"));
            }
        });
        Accounts = _accountFactory.CreateClient();
        await Task.CompletedTask;
    }

    public async Task StopAccountServiceAsync()
    {
        Accounts?.Dispose();
        if (_accountFactory is not null)
        {
            await _accountFactory.DisposeAsync();
            _accountFactory = null;
        }
    }

    private void ApplyKafka(IWebHostBuilder b)
    {
        b.UseSetting("Kafka:BootstrapServers", Bootstrap);
        b.UseSetting("Kafka:Retry:InPlaceAttempts", InPlaceAttempts.ToString());
        for (var i = 0; i < RetryRounds; i++)
        {
            b.UseSetting($"Kafka:Retry:RetryDelays:{i}", RetryDelay.ToString());
        }
    }

    public override async Task DisposeAsync()
    {
        Transfers?.Dispose();
        if (_transferFactory is not null) await _transferFactory.DisposeAsync();
        await StopAccountServiceAsync();
        await base.DisposeAsync();
    }

    // ---- helpers ----

    public async Task<Guid> NewAccountAsync(decimal balance)
    {
        var response = await Accounts.PostAsJsonAsync("/api/accounts", new { ownerName = "qa", initialBalance = balance });
        Assert.True(response.IsSuccessStatusCode, await response.Content.ReadAsStringAsync());
        return (await response.Content.ReadFromJsonAsync<JsonElement>()).GetProperty("id").GetGuid();
    }

    public async Task<decimal> BalanceAsync(Guid accountId) =>
        (await Accounts.GetFromJsonAsync<JsonElement>($"/api/accounts/{accountId}")).GetProperty("balance").GetDecimal();

    public async Task<Guid> PostTransferAsync(Guid from, Guid to, decimal amount)
    {
        var response = await Transfers.PostTransferAsync(new { fromAccountId = from, toAccountId = to, amount });
        Assert.True(response.IsSuccessStatusCode, await response.Content.ReadAsStringAsync());
        return (await response.Content.ReadFromJsonAsync<JsonElement>()).GetProperty("transferId").GetGuid();
    }

    public Task<JsonElement> WaitForStatusAsync(Guid transferId, string status, TimeSpan? timeout = null) =>
        PollAsync(() => Transfers.GetFromJsonAsync<JsonElement>($"/api/transfers/{transferId}"),
            t => t.GetProperty("status").GetString() == status, timeout ?? TimeSpan.FromSeconds(60), $"transfer {transferId} -> {status}");

    public Task<long> AccountCountAsync(string sql, params (string, object)[] args) => ScalarAsync(AccountCs, sql, args);

    // ---- raw reading (headers, non-JSON payloads) ----

    /// <summary>
    /// Reads <paramref name="topic"/> from the beginning until <paramref name="stopWhen"/> is true for the messages seen so far
    /// or <paramref name="timeout"/> passes. With no <paramref name="stopWhen"/> it simply reads for the whole timeout.
    /// </summary>
    public List<RawMessage> ReadRaw(string topic, Func<IReadOnlyList<RawMessage>, bool>? stopWhen = null, TimeSpan? timeout = null)
    {
        using var consumer = new ConsumerBuilder<string, byte[]>(new ConsumerConfig
        {
            BootstrapServers = Bootstrap,
            GroupId = "test-reader-" + Guid.NewGuid().ToString("N"),
            AutoOffsetReset = AutoOffsetReset.Earliest,
            EnableAutoCommit = false,
        }).Build();
        consumer.Subscribe(topic);

        var messages = new List<RawMessage>();
        var deadline = DateTime.UtcNow + (timeout ?? TimeSpan.FromSeconds(30));
        while (DateTime.UtcNow < deadline)
        {
            var cr = consumer.Consume(TimeSpan.FromMilliseconds(300));
            if (cr is null)
            {
                continue;
            }

            var headers = new Dictionary<string, string>();
            foreach (var h in cr.Message.Headers ?? [])
            {
                headers[h.Key] = Encoding.UTF8.GetString(h.GetValueBytes());
            }

            messages.Add(new RawMessage(cr.Message.Key, cr.Message.Value, headers, cr.Partition.Value, cr.Offset.Value, cr.Message.Timestamp.UtcDateTime));
            if (stopWhen?.Invoke(messages) == true)
            {
                break;
            }
        }

        return messages;
    }

    /// <summary>Produces arbitrary bytes with arbitrary headers (e.g. a poison payload, or a hand-made retry copy).</summary>
    public async Task ProduceRawAsync(string topic, string key, byte[] value, IReadOnlyDictionary<string, string> headers)
    {
        using var producer = new ProducerBuilder<string, byte[]>(new ProducerConfig
        {
            BootstrapServers = Bootstrap,
            Acks = Acks.All,
            EnableIdempotence = true,
            Partitioner = Partitioner.Murmur2Random,
        }).Build();
        var h = new Headers();
        foreach (var (k, v) in headers)
        {
            h.Add(k, Encoding.UTF8.GetBytes(v));
        }

        await producer.ProduceAsync(topic, new Message<string, byte[]> { Key = key, Value = value, Headers = h });
    }
}
