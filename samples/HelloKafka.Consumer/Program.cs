using System.Runtime.InteropServices;
using System.Text;
using System.Text.Json;
using Confluent.Kafka;
using Microsoft.Extensions.Configuration;
using TransferMoney.Shared.Contracts;
using TransferMoney.Shared.Kafka;

// Hello Kafka - consumer.
// Usage:
//   dotnet run --project samples/HelloKafka.Consumer -- [--group hello-group]
//
// Start 2-3 copies with the same --group to watch partitions being split between them (rebalance).
// Start one with a different --group to see that every group gets every message.
// Stop with Ctrl+C: the consumer leaves the group cleanly.

string? groupArg = null;

for (var i = 0; i < args.Length; i++)
{
    switch (args[i])
    {
        case "--group" when i + 1 < args.Length:
            groupArg = args[++i];
            break;
        default:
            Console.Error.WriteLine($"Unknown or invalid argument '{args[i]}'.");
            Console.Error.WriteLine("Usage: [--group <groupId>]");
            return 1;
    }
}

var configuration = new ConfigurationBuilder()
    .SetBasePath(AppContext.BaseDirectory)
    .AddJsonFile("appsettings.json", optional: true)
    .AddEnvironmentVariables()
    .Build();

var kafka = configuration.GetKafkaOptions();
var groupId = groupArg ?? kafka.GroupId ?? "hello-group";

// Shared defaults: EnableAutoCommit = false, AutoOffsetReset = Earliest (see KafkaConfigFactory).
var consumerConfig = kafka.CreateConsumerConfig(groupId);

// Ctrl+C (SIGINT) and SIGTERM (e.g. `timeout`, `docker stop`) both stop the loop below.
using var cts = new CancellationTokenSource();
void Stop(PosixSignalContext ctx)
{
    ctx.Cancel = true; // don't kill the process; let the loop finish and Close() the consumer
    cts.Cancel();
}
using var sigInt = PosixSignalRegistration.Create(PosixSignal.SIGINT, Stop);
using var sigTerm = PosixSignalRegistration.Create(PosixSignal.SIGTERM, Stop);

using var consumer = new ConsumerBuilder<string?, byte[]>(consumerConfig)
    // Called when the group coordinator gives this member its partitions (at start and after every rebalance).
    .SetPartitionsAssignedHandler((_, partitions) =>
        Console.WriteLine($"[rebalance] ASSIGNED: {FormatPartitions(partitions)}"))
    // Called before partitions are taken away (another member joined/left, or we are closing).
    // Because we commit after every message there is nothing pending to commit here.
    .SetPartitionsRevokedHandler((_, partitions) =>
        Console.WriteLine($"[rebalance] REVOKED:  {FormatPartitions(partitions.Select(p => p.TopicPartition))}"))
    // Called when partitions were lost without a clean revoke (e.g. we missed the session timeout).
    .SetPartitionsLostHandler((_, partitions) =>
        Console.WriteLine($"[rebalance] LOST:     {FormatPartitions(partitions.Select(p => p.TopicPartition))}"))
    .SetErrorHandler((_, error) => Console.Error.WriteLine($"[kafka error] {error.Code}: {error.Reason}"))
    .Build();

consumer.Subscribe(Topics.DemoHello);
Console.WriteLine($"Consuming '{Topics.DemoHello}' on {kafka.BootstrapServers} as group '{groupId}'. Ctrl+C to stop.");

var exitCode = 0;
try
{
    while (!cts.IsCancellationRequested)
    {
        ConsumeResult<string?, byte[]> result;
        try
        {
            // Blocks until a message arrives or the token is cancelled.
            result = consumer.Consume(cts.Token);
        }
        catch (ConsumeException ex) when (!ex.Error.IsFatal)
        {
            // Non-fatal errors are reported here instead of being retried silently, e.g.
            // UnknownTopicOrPart when 'demo.hello' was never created. The consumer itself is
            // still healthy, so wait a moment and try again (the topic may appear later).
            Console.Error.WriteLine($"[consume error] {ex.Error.Code}: {ex.Error.Reason}");
            if (ex.Error.Code == ErrorCode.UnknownTopicOrPart)
            {
                Console.Error.WriteLine($"  Topic '{Topics.DemoHello}' missing? Run `make up` (or ./scripts/create-topics.sh).");
            }
            await Task.Delay(TimeSpan.FromSeconds(2), cts.Token);
            continue;
        }

        var key = result.Message.Key ?? "<null>";
        string value;
        if (result.Message.Value is null)
        {
            // A null value is a "tombstone" (used to delete a key in compacted topics). Nothing to parse.
            value = "<null value (tombstone)>";
        }
        else
        {
            try
            {
                var hello = EventSerializer.DeserializeMessage<HelloMessage>(result.Message.Value);
                value = $"#{hello.Sequence} \"{hello.Text}\" sentAt={hello.SentAt:HH:mm:ss.fff}";
            }
            catch (JsonException)
            {
                // Not a HelloMessage (e.g. typed by hand in Kafka UI). Show it raw and move on.
                value = $"<not a HelloMessage> {Encoding.UTF8.GetString(result.Message.Value)}";
            }
        }

        Console.WriteLine($"partition={result.Partition.Value} offset={result.Offset.Value,-4} key={key,-8} value={value}");

        // Manual commit AFTER processing = at-least-once delivery.
        // If the process crashes before this line, the message was not committed, so the group
        // reads it again after restart (possible duplicate, never a lost message).
        // Auto-commit could commit an offset before we finished processing -> message lost on crash.
        // Commit(result) stores offset + 1, i.e. "the next message I want to read".
        consumer.Commit(result);
    }
}
catch (OperationCanceledException)
{
    // Ctrl+C / SIGTERM: fall through to Close().
}
catch (ConsumeException ex)
{
    // Only fatal errors get here (non-fatal ones are retried inside the loop): the consumer
    // instance is unusable and must be recreated, so stop the program.
    Console.Error.WriteLine($"[fatal consume error] {ex.Error.Code}: {ex.Error.Reason}");
    exitCode = 1;
}
finally
{
    // Close() leaves the group right away, so the remaining members get our partitions
    // immediately instead of waiting for the session timeout (~45 s) to notice we are gone.
    Console.WriteLine("Closing consumer (leaving the group)...");
    consumer.Close();
}

return exitCode;

static string FormatPartitions(IEnumerable<TopicPartition> partitions)
{
    var list = partitions.Select(p => p.Partition.Value).Order().ToList();
    return list.Count == 0 ? "(none)" : "partitions [" + string.Join(", ", list) + "]";
}
