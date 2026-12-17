using System.Text.Json;
using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Microsoft.EntityFrameworkCore;
using Npgsql;
using Testcontainers.Kafka;
using Testcontainers.PostgreSql;
using Testcontainers.Redis;
using TransferMoney.AccountService.Data;
using TransferMoney.Shared.Contracts;

namespace TransferMoney.Reliability.Tests;

/// <summary>A message read back from a topic by <see cref="InfraFixture.ReadTopicAsync"/>.</summary>
public sealed record ReadMessage(string Key, Guid EventId, byte[] Value, int Partition, long Offset);

/// <summary>
/// Real Kafka (topic auto-creation OFF, like a production cluster) + Postgres. The standard topics from
/// <see cref="Topics.All"/> are created up front.
/// </summary>
public class InfraFixture : IAsyncLifetime
{
    protected readonly KafkaContainer Kafka = new KafkaBuilder("apache/kafka:4.1.1")
        .WithEnvironment("KAFKA_AUTO_CREATE_TOPICS_ENABLE", "false")
        .Build();

    protected readonly PostgreSqlContainer Postgres = new PostgreSqlBuilder("postgres:17")
        .WithCommand("-c", "max_connections=500")
        .Build();

    protected readonly RedisContainer Redis = new RedisBuilder("redis:7-alpine").Build();

    public string RedisConnectionString => Redis.GetConnectionString();

    public string Bootstrap => Kafka.GetBootstrapAddress();

    public virtual async Task InitializeAsync()
    {
        await Task.WhenAll(Kafka.StartAsync(), Postgres.StartAsync(), Redis.StartAsync());
        await CreateTopicsAsync(Topics.All.Select(t => (t.Name, t.Partitions)));
    }

    public virtual async Task DisposeAsync()
    {
        await Kafka.DisposeAsync();
        await Postgres.DisposeAsync();
        await Redis.DisposeAsync();
    }

    public string ConnectionString(string database) =>
        new NpgsqlConnectionStringBuilder(Postgres.GetConnectionString()) { Database = database, Pooling = true, MaxPoolSize = 20 }.ConnectionString;

    /// <summary>Creates a fresh account_db-shaped database (production migrations) and returns its connection string.</summary>
    public async Task<string> CreateAccountDatabaseAsync()
    {
        var cs = ConnectionString("account_" + Guid.NewGuid().ToString("N")[..12]);
        await using var ctx = NewAccountContext(cs);
        await ctx.Database.MigrateAsync();
        return cs;
    }

    public static AccountDbContext NewAccountContext(string cs) => new(new DbContextOptionsBuilder<AccountDbContext>()
        .UseNpgsql(cs)
        .UseSnakeCaseNamingConvention()
        .Options);

    public async Task CreateTopicsAsync(IEnumerable<(string Name, int Partitions)> topics)
    {
        using var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = Bootstrap }).Build();
        await admin.CreateTopicsAsync(topics.Select(t => new TopicSpecification
        {
            Name = t.Name,
            NumPartitions = t.Partitions,
            ReplicationFactor = 1,
        }));
    }

    public async Task ProduceAsync(string topic, string key, byte[] value, string eventType)
    {
        using var producer = new ProducerBuilder<string, byte[]>(new ProducerConfig
        {
            BootstrapServers = Bootstrap,
            Acks = Acks.All,
            EnableIdempotence = true,
            Partitioner = Partitioner.Murmur2Random,
        }).Build();
        await producer.ProduceAsync(topic, new Message<string, byte[]>
        {
            Key = key,
            Value = value,
            Headers = new Headers { { MessageHeaders.EventType, System.Text.Encoding.UTF8.GetBytes(eventType) } },
        });
    }

    /// <summary>
    /// Reads <paramref name="topic"/> from the beginning with a throw-away group until <paramref name="stopWhen"/> says
    /// the messages seen so far are enough, or until <paramref name="idleFor"/> / <paramref name="timeout"/> passes.
    /// </summary>
    public List<ReadMessage> ReadTopic(string topic, Func<IReadOnlyList<ReadMessage>, bool>? stopWhen = null,
        TimeSpan? timeout = null, TimeSpan? idleFor = null)
    {
        using var consumer = new ConsumerBuilder<string, byte[]>(new ConsumerConfig
        {
            BootstrapServers = Bootstrap,
            GroupId = "test-reader-" + Guid.NewGuid().ToString("N"),
            AutoOffsetReset = AutoOffsetReset.Earliest,
            EnableAutoCommit = false,
        }).Build();
        consumer.Subscribe(topic);

        var messages = new List<ReadMessage>();
        var deadline = DateTime.UtcNow + (timeout ?? TimeSpan.FromSeconds(30));
        var lastMessage = DateTime.UtcNow;
        var idle = idleFor ?? TimeSpan.FromSeconds(4);
        while (DateTime.UtcNow < deadline)
        {
            var cr = consumer.Consume(TimeSpan.FromMilliseconds(500));
            if (cr is null)
            {
                if (stopWhen is null && DateTime.UtcNow - lastMessage > idle && messages.Count > 0)
                {
                    break;
                }

                continue;
            }

            lastMessage = DateTime.UtcNow;
            using var doc = JsonDocument.Parse(cr.Message.Value);
            messages.Add(new ReadMessage(cr.Message.Key, doc.RootElement.GetProperty("eventId").GetGuid(),
                cr.Message.Value, cr.Partition.Value, cr.Offset.Value));
            if (stopWhen?.Invoke(messages) == true)
            {
                break;
            }
        }

        return messages;
    }

    public static async Task<T> PollAsync<T>(Func<Task<T>> read, Func<T, bool> done, TimeSpan? timeout = null, string? what = null)
    {
        var deadline = DateTime.UtcNow + (timeout ?? TimeSpan.FromSeconds(60));
        T value;
        do
        {
            value = await read();
            if (done(value))
            {
                return value;
            }

            await Task.Delay(200);
        }
        while (DateTime.UtcNow < deadline);

        throw new TimeoutException($"Condition not met in time{(what is null ? "" : ": " + what)}. Last value: {value}");
    }

    public static async Task<long> ScalarAsync(string cs, string sql, params (string Name, object Value)[] args)
    {
        await using var conn = new NpgsqlConnection(cs);
        await conn.OpenAsync();
        await using var cmd = new NpgsqlCommand(sql, conn);
        foreach (var (name, value) in args)
        {
            cmd.Parameters.AddWithValue(name, value);
        }

        return Convert.ToInt64(await cmd.ExecuteScalarAsync());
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
