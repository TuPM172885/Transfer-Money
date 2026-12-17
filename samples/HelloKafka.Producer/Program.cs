using Confluent.Kafka;
using Microsoft.Extensions.Configuration;
using TransferMoney.Shared.Contracts;
using TransferMoney.Shared.Kafka;

// Hello Kafka - producer.
// Usage:
//   dotnet run --project samples/HelloKafka.Producer -- [--count 10] [--key <value> | --no-key]
//
//   (default)     key = "user-0", "user-1", "user-2", "user-0", ... -> same key always lands on the same partition
//   --key alice   every message gets key "alice"                    -> all messages on one partition
//   --no-key      key = null                                        -> the client picks the partition itself

var count = 10;
string? fixedKey = null;
var noKey = false;

for (var i = 0; i < args.Length; i++)
{
    switch (args[i])
    {
        case "--count" when i + 1 < args.Length && int.TryParse(args[i + 1], out var n) && n > 0:
            count = n;
            i++;
            break;
        case "--key" when i + 1 < args.Length:
            fixedKey = args[++i];
            break;
        case "--no-key":
            noKey = true;
            break;
        default:
            Console.Error.WriteLine($"Unknown or invalid argument '{args[i]}'.");
            Console.Error.WriteLine("Usage: [--count <n>] [--key <value> | --no-key]");
            return 1;
    }
}

if (noKey && fixedKey is not null)
{
    Console.Error.WriteLine("Use either --key or --no-key, not both.");
    return 1;
}

// appsettings.json next to the binary, overridable with env vars such as Kafka__BootstrapServers.
var configuration = new ConfigurationBuilder()
    .SetBasePath(AppContext.BaseDirectory)
    .AddJsonFile("appsettings.json", optional: true)
    .AddEnvironmentVariables()
    .Build();

var kafka = configuration.GetKafkaOptions();

// Shared defaults: EnableIdempotence = true, Acks = All (see KafkaConfigFactory).
var producerConfig = kafka.CreateProducerConfig();

// Key: string (nullable, for --no-key). Value: UTF-8 JSON bytes of HelloMessage.
using var producer = new ProducerBuilder<string?, byte[]>(producerConfig).Build();

Console.WriteLine($"Producing {count} message(s) to '{Topics.DemoHello}' on {kafka.BootstrapServers} " +
                  $"(key mode: {(noKey ? "no key" : fixedKey is not null ? $"fixed '{fixedKey}'" : "user-(i % 3)")})");
Console.WriteLine();

for (var i = 0; i < count; i++)
{
    string? key = noKey ? null : fixedKey ?? $"user-{i % 3}";
    var hello = new HelloMessage(i, $"Hello Kafka #{i}", DateTimeOffset.UtcNow);

    try
    {
        // ProduceAsync completes when the broker has acknowledged the write (Acks=All),
        // so the result already tells us which partition and offset the message got.
        var result = await producer.ProduceAsync(Topics.DemoHello, new Message<string?, byte[]>
        {
            Key = key,
            Value = EventSerializer.SerializeMessage(hello),
        });

        Console.WriteLine($"seq={i,-3} key={key ?? "<null>",-8} -> partition={result.Partition.Value} offset={result.Offset.Value}");
    }
    catch (ProduceException<string?, byte[]> ex)
    {
        Console.Error.WriteLine($"seq={i,-3} key={key ?? "<null>",-8} -> FAILED: {ex.Error.Reason}");
    }
}

// Wait for anything still in the client's internal queue before exiting.
producer.Flush(TimeSpan.FromSeconds(10));
return 0;
