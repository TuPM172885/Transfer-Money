using Confluent.Kafka;
using Microsoft.Extensions.Options;
using Serilog;
using TransferMoney.NotificationService.Consumers;
using TransferMoney.NotificationService.Hubs;
using TransferMoney.Shared.Contracts;
using TransferMoney.Shared.Kafka;

// Phase 5: consumes saga events and pushes them to the browser over SignalR (hub /hubs/transfers).
// No database: no inbox, no outbox (ADR 0003 open issue 8: a duplicate push is harmless).

// Bootstrap logger: lets us log errors that happen before the host is built.
Log.Logger = new LoggerConfiguration()
    .WriteTo.Console()
    .CreateBootstrapLogger();

try
{
    var builder = WebApplication.CreateBuilder(args);

    // Serilog replaces the default logging; levels come from the "Serilog" section of appsettings.json.
    builder.Services.AddSerilog((services, logger) => logger
        .ReadFrom.Configuration(builder.Configuration)
        .ReadFrom.Services(services)
        .Enrich.FromLogContext()
        .Enrich.WithProperty("Service", "NotificationService")
        .WriteTo.Console(outputTemplate: "[{Timestamp:HH:mm:ss} {Level:u3}] [{Service}] {Message:lj}{NewLine}{Exception}"));

    builder.Services.AddKafkaOptions(builder.Configuration);

    builder.Services.AddSignalR();
    builder.Services.AddSingleton<TransferNotifier>();

    // One consumer (+ its retry twin) per topic, each in its own group "notification-service.<topic>".
    //
    // AutoOffsetReset = Latest, unlike the rest of the project (Earliest). AutoOffsetReset only decides where a
    // group starts when it has NO committed offset for a partition, i.e. the very first time this group runs
    // (or after its offsets expired / were deleted). Earliest would then replay the whole topic history and push
    // thousands of stale "COMPLETED" notifications to whoever is connected. A live notification is only worth
    // something now, so a new group starts at the end of the topic. After that the group has committed offsets and
    // resumes from them on every restart (events that arrived while we were down are still pushed, late).
    // Gotcha: if the service stops before it ever committed (no event consumed yet), the next start is again
    // "no offset" -> Latest, and the events produced in between are skipped. For notifications that is fine; for
    // business consumers (Account/Transfer Service) it would lose money movements, which is why they use Earliest.
    // The same setting also applies to each notification retry worker (its group on <topic>.retry): a new retry
    // group starts at the end of the retry topic, so retry copies produced before its first commit are skipped.
    // Acceptable for notifications (a lost retry is a missed push, not lost money).
    const string service = "notification-service";
    builder.Services.AddKafkaConsumer<AccountDebited, AccountDebitedNotificationHandler>(service, AutoOffsetReset.Latest);
    builder.Services.AddKafkaConsumer<AccountCreditFailed, AccountCreditFailedNotificationHandler>(service, AutoOffsetReset.Latest);
    builder.Services.AddKafkaConsumer<TransferCompleted, TransferCompletedNotificationHandler>(service, AutoOffsetReset.Latest);
    builder.Services.AddKafkaConsumer<TransferFailed, TransferFailedNotificationHandler>(service, AutoOffsetReset.Latest);

    var app = builder.Build();

    app.UseSerilogRequestLogging();

    app.MapGet("/health", () => Results.Ok(new { status = "OK", service = "NotificationService" }));
    // WebSockets first, then SSE / long polling. The Vite dev server proxies /hubs (ws: true), so no CORS is needed.
    app.MapHub<TransferHub>("/hubs/transfers");

    var kafka = app.Services.GetRequiredService<IOptions<KafkaOptions>>().Value;
    // No single group id: each consumer has its own group (ConsumerGroupNames.For), logged when it starts.
    app.Logger.LogInformation("Kafka: {BootstrapServers}, clientId={ClientId}", kafka.BootstrapServers, kafka.ClientId);

    await app.RunAsync();
    return 0;
}
// HostAbortedException is thrown on purpose when EF Core tooling (dotnet ef) builds the host
// to discover the DbContext and then stops it. That is not a crash, so let it pass.
catch (Exception ex) when (ex is not HostAbortedException)
{
    Log.Fatal(ex, "NotificationService terminated unexpectedly");
    return 1; // non-zero exit code so scripts / docker see the failure
}
finally
{
    Log.CloseAndFlush();
}
