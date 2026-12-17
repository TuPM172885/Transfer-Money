using System.Globalization;
using System.Text;
using Confluent.Kafka;
using Microsoft.Extensions.Configuration;
using TransferMoney.Shared.Contracts;
using TransferMoney.Shared.Kafka;

// DLQ replay tool (ADR 0004 section 7). See README.md.
// Usage:
//   dotnet run --project tools/DlqReplay -- list <topic>
//   dotnet run --project tools/DlqReplay -- replay <topic> --offset <n>
//   dotnet run --project tools/DlqReplay -- replay <topic> --all
//
// <topic> is the ORIGINAL topic (e.g. account.credit-requested); the tool reads <topic>.dlq.
// Replay re-produces the same value bytes, key and eventType header to the original topic (x-* headers dropped),
// then commits the DLQ offset in group "ops.dlq-replay" so the same message is not replayed twice by --all.
// The eventId does not change, so a message that was in fact already processed is skipped by the consumer's inbox.

const string ReplayGroup = "ops.dlq-replay";
var readTimeout = TimeSpan.FromSeconds(10);

if (args.Length < 2 || args[0] is not ("list" or "replay"))
{
    return Usage();
}

var command = args[0];
var topic = args[1].EndsWith(".dlq", StringComparison.Ordinal) ? args[1][..^".dlq".Length] : args[1];
if (!Topics.WithRetryAndDlq.Contains(topic))
{
    Console.Error.WriteLine($"'{args[1]}' is not a topic with a DLQ. Known: {string.Join(", ", Topics.WithRetryAndDlq)}");
    return 1;
}

long? singleOffset = null;
var all = false;
for (var i = 2; i < args.Length; i++)
{
    switch (args[i])
    {
        case "--offset" when i + 1 < args.Length && long.TryParse(args[i + 1], CultureInfo.InvariantCulture, out var n) && n >= 0:
            singleOffset = n;
            i++;
            break;
        case "--all":
            all = true;
            break;
        default:
            Console.Error.WriteLine($"Unknown or invalid argument '{args[i]}'.");
            return Usage();
    }
}

if (command == "replay" && (singleOffset is null) == !all)
{
    Console.Error.WriteLine("replay needs exactly one of --offset <n> or --all.");
    return Usage();
}

var dlq = Topics.DlqOf(topic);

// appsettings.json next to the binary, overridable with env vars such as Kafka__BootstrapServers.
var configuration = new ConfigurationBuilder()
    .SetBasePath(AppContext.BaseDirectory)
    .AddJsonFile("appsettings.json", optional: true)
    .AddEnvironmentVariables()
    .Build();
var kafka = configuration.GetKafkaOptions();

// Manual Assign (no Subscribe): we decide exactly which offsets to read. The group id is only used to store
// how far --all has replayed (committed offset), not to share partitions with anybody.
using var consumer = new ConsumerBuilder<string?, byte[]?>(kafka.CreateConsumerConfig(ReplayGroup)).Build();

// The DLQ topics have 1 partition (ADR 0004 section 2); partition 0 is all there is.
var tp = new TopicPartition(dlq, new Partition(0));
var watermarks = consumer.QueryWatermarkOffsets(tp, readTimeout);
var committed = consumer.Committed([tp], readTimeout).Single().Offset;
var replayedUpTo = committed.IsSpecial ? watermarks.Low : committed; // first offset not yet replayed by --all

Console.WriteLine($"{dlq}: offsets {watermarks.Low.Value}..{watermarks.High.Value - 1} " +
                  $"({watermarks.High.Value - watermarks.Low.Value} message(s)), group {ReplayGroup} replayed up to offset {replayedUpTo.Value}");

return command switch
{
    "list" => List(),
    _ when all => await ReplayAllAsync(),
    _ => await ReplayOneAsync(singleOffset!.Value),
};

int List()
{
    var messages = Read(watermarks.Low, watermarks.High);
    Console.WriteLine();
    Console.WriteLine($"{"OFFSET",-7} {"REPLAYED",-8} {"KEY",-36} {"EVENT TYPE",-20} {"RETRY",-5} ERROR");
    foreach (var m in messages)
    {
        var error = Header(m, MessageHeaders.Error) ?? "";
        var errorType = Header(m, MessageHeaders.ErrorType);
        if (errorType is not null)
        {
            error = $"[{errorType[(errorType.LastIndexOf('.') + 1)..]}] {error}";
        }

        Console.WriteLine($"{m.Offset.Value,-7} {(m.Offset < replayedUpTo ? "yes" : "no"),-8} {m.Message.Key ?? "<null>",-36} " +
                          $"{Header(m, MessageHeaders.EventType) ?? "?",-20} {Header(m, MessageHeaders.RetryCount) ?? "?",-5} {Truncate(error, 120)}");
    }

    return 0;
}

async Task<int> ReplayAllAsync()
{
    var messages = Read(replayedUpTo, watermarks.High);
    if (messages.Count == 0)
    {
        Console.WriteLine("Nothing to replay.");
        return 0;
    }

    using var producer = BuildProducer();
    foreach (var m in messages)
    {
        await ReplayAsync(producer, m);
        // Commit after the broker acked the replayed copy: a crash in between replays it again (the inbox dedups).
        consumer.Commit([new TopicPartitionOffset(tp, m.Offset + 1)]);
    }

    Console.WriteLine($"Replayed {messages.Count} message(s); group {ReplayGroup} now at offset {messages[^1].Offset.Value + 1}.");
    return 0;
}

async Task<int> ReplayOneAsync(long offset)
{
    if (offset < watermarks.Low.Value || offset >= watermarks.High.Value)
    {
        Console.Error.WriteLine($"Offset {offset} is not in {dlq} ({watermarks.Low.Value}..{watermarks.High.Value - 1}).");
        return 1;
    }

    var m = Read(new Offset(offset), new Offset(offset + 1)).Single();
    using var producer = BuildProducer();
    await ReplayAsync(producer, m);

    // Only move the group's position if this is exactly the next message --all would replay; committing a later offset
    // would make --all skip the earlier, not yet replayed messages.
    if (offset == replayedUpTo.Value)
    {
        consumer.Commit([new TopicPartitionOffset(tp, offset + 1)]);
        Console.WriteLine($"Group {ReplayGroup} now at offset {offset + 1}.");
    }
    else
    {
        Console.WriteLine($"Group {ReplayGroup} stays at offset {replayedUpTo.Value} (offset {offset} was replayed out of order).");
    }

    return 0;
}

List<ConsumeResult<string?, byte[]?>> Read(Offset from, Offset toExclusive)
{
    var list = new List<ConsumeResult<string?, byte[]?>>();
    if (from >= toExclusive)
    {
        return list;
    }

    consumer.Assign(new TopicPartitionOffset(tp, from));
    while (true)
    {
        var r = consumer.Consume(readTimeout) ?? throw new TimeoutException($"No message from {dlq} within {readTimeout}.");
        list.Add(r);
        if (r.Offset.Value >= toExclusive.Value - 1)
        {
            break;
        }
    }

    consumer.Unassign();
    return list;
}

IProducer<string?, byte[]?> BuildProducer() =>
    // Shared defaults: EnableIdempotence = true, Acks = All (see KafkaConfigFactory).
    new ProducerBuilder<string?, byte[]?>(kafka.CreateProducerConfig()).Build();

async Task ReplayAsync(IProducer<string?, byte[]?> producer, ConsumeResult<string?, byte[]?> m)
{
    // Always the topic given on the command line; a DLQ message that says it came from elsewhere is not replayed.
    var target = topic;
    if (Header(m, MessageHeaders.OriginalTopic) is { } original && original != topic)
    {
        Console.Error.WriteLine($"SKIPPED {dlq} @ {m.Offset.Value}: x-original-topic={original} but replay target is {topic}.");
        return;
    }

    // Keep the original headers (eventType, ...) but drop every x-* header: on the original topic the message must look
    // like it did the first time, so a new failure starts a fresh retry cycle with fresh x-original-* headers.
    var headers = new Headers();
    foreach (var h in m.Message.Headers ?? [])
    {
        if (!h.Key.StartsWith("x-", StringComparison.Ordinal))
        {
            headers.Add(h.Key, h.GetValueBytes());
        }
    }

    var result = await producer.ProduceAsync(target, new Message<string?, byte[]?>
    {
        Key = m.Message.Key,
        Value = m.Message.Value,
        Headers = headers,
    });

    Console.WriteLine($"Replayed {dlq} @ {m.Offset.Value} -> {result.Topic} [{result.Partition.Value}] @ {result.Offset.Value}, " +
                      $"key={m.Message.Key ?? "<null>"}, eventType={Header(m, MessageHeaders.EventType) ?? "?"}");
}

static string? Header(ConsumeResult<string?, byte[]?> m, string key) =>
    m.Message.Headers is { } h && h.TryGetLastBytes(key, out var bytes) ? Encoding.UTF8.GetString(bytes) : null;

static string Truncate(string s, int max) => s.Length <= max ? s : s[..(max - 3)] + "...";

static int Usage()
{
    Console.Error.WriteLine("""
        Usage:
          list   <topic>                     show the messages of <topic>.dlq
          replay <topic> --offset <n>        re-produce one DLQ message to <topic>
          replay <topic> --all               re-produce every DLQ message not replayed yet (group ops.dlq-replay)
        <topic> is the original topic, e.g. account.credit-requested.
        """);
    return 1;
}
