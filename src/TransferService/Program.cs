using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Options;
using Serilog;
using TransferMoney.Shared.Contracts;
using TransferMoney.Shared.Data;
using TransferMoney.Shared.Inbox;
using TransferMoney.Shared.Kafka;
using TransferMoney.Shared.Outbox;
using TransferMoney.TransferService.Api;
using TransferMoney.TransferService.Consumers;
using TransferMoney.TransferService.Data;
using TransferMoney.TransferService.Experiments;
using TransferMoney.TransferService.Idempotency;
using TransferMoney.TransferService.Saga;

// Phase 4: REST API + saga state machine driven by Account Service events, with the transactional outbox,
// an idempotent consumer (processed_messages) and retry topics + DLQ (ADR 0004).
// Phase 5: Redis idempotency key on POST /api/transfers (header Idempotency-Key, see IdempotencyStore).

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
        .Enrich.WithProperty("Service", "TransferService")
        .WriteTo.Console(outputTemplate: "[{Timestamp:HH:mm:ss} {Level:u3}] [{Service}] {Message:lj}{NewLine}{Exception}"));

    builder.Services.AddDbContext<TransferDbContext>((services, options) => options
        .UseNpgsql(builder.Configuration.GetConnectionString("Postgres"))
        .UseSnakeCaseNamingConvention()
        // Wakes the outbox publisher right after a transaction with outbox rows commits.
        .AddInterceptors(services.GetRequiredService<OutboxSignalInterceptor>()));

    // Redis: idempotency keys of POST /api/transfers (docs/PLAN.md section 6).
    builder.Services.AddRedis(builder.Configuration);

    builder.Services.AddKafkaOptions(builder.Configuration);
    // Events are written to outbox_messages in the same transaction as the transfer; OutboxPublisher sends them.
    builder.Services.AddOutbox<TransferDbContext>();
    builder.Services.AddInbox<TransferDbContext>();

    // One consumer per Account Service result topic, each in its own group (ConsumerGroupNames.For), plus a retry
    // consumer of <topic>.retry with the same handler (failures: in-place retries -> .retry rounds -> .dlq, ADR 0004).
    builder.Services.AddScoped<TransferEventHandler>();
    const string service = ConsumerGroups.Service;
    builder.Services.AddKafkaConsumer<AccountDebited, AccountResultHandler<AccountDebited>>(service);
    builder.Services.AddKafkaConsumer<AccountDebitFailed, AccountResultHandler<AccountDebitFailed>>(service);
    builder.Services.AddKafkaConsumer<AccountCredited, AccountResultHandler<AccountCredited>>(service);
    builder.Services.AddKafkaConsumer<AccountCreditFailed, AccountResultHandler<AccountCreditFailed>>(service);
    builder.Services.AddKafkaConsumer<AccountRefunded, AccountResultHandler<AccountRefunded>>(service);

    // EXPERIMENT-ONLY switches (all off by default), see ExperimentOptions.
    builder.Services.Configure<ExperimentOptions>(builder.Configuration.GetSection(ExperimentOptions.SectionName));

    var app = builder.Build();

    // Make experiment flags impossible to miss in the log.
    foreach (var flag in app.Services.GetRequiredService<IOptions<ExperimentOptions>>().Value.DescribeActiveFlags())
    {
        app.Logger.LogWarning("EXPERIMENT FLAG ON: {Flag}", flag);
    }

    // Local dev convenience: create transfer_db and apply pending migrations at startup.
    // In production you would run migrations as a separate deployment step instead.
    // Runs before app.Run(), i.e. before the consumers start, so they never see a missing table.
    // Under a Postgres advisory lock (StartupMigrations), so instances starting at the same time do not race.
    // Advisory lock key for migrating transfer_db: any constant nothing else uses; distinct per database/service so
    // AccountService and TransferService never wait for each other.
    const long TransferDbMigrationLockKey = 7_100_002;
    await using (var scope = app.Services.CreateAsyncScope())
    {
        await scope.ServiceProvider.GetRequiredService<TransferDbContext>().MigrateExclusiveAsync(TransferDbMigrationLockKey);
    }

    app.UseSerilogRequestLogging();

    app.MapGet("/health", () => Results.Ok(new { status = "OK", service = "TransferService" }));
    app.MapTransferEndpoints();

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
    Log.Fatal(ex, "TransferService terminated unexpectedly");
    return 1; // non-zero exit code so scripts / docker see the failure
}
finally
{
    Log.CloseAndFlush();
}

