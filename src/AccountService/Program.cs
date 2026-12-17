using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Options;
using Serilog;
using TransferMoney.AccountService.Api;
using TransferMoney.AccountService.Caching;
using TransferMoney.AccountService.Consumers;
using TransferMoney.AccountService.Data;
using TransferMoney.AccountService.Experiments;
using TransferMoney.Shared.Contracts;
using TransferMoney.Shared.Inbox;
using TransferMoney.Shared.Kafka;
using TransferMoney.Shared.Outbox;

// Phase 4: account API + the saga consumers (debit, credit, refund) with the transactional outbox, an idempotent
// consumer (processed_messages), compensation (credit failed -> refund) and retry topics + DLQ (ADR 0004).
// Phase 5: Redis cache-aside for GET /api/accounts/{id}, evicted by the handlers after each balance commit.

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
        .Enrich.WithProperty("Service", "AccountService")
        .WriteTo.Console(outputTemplate: "[{Timestamp:HH:mm:ss} {Level:u3}] [{Service}] {Message:lj}{NewLine}{Exception}"));

    builder.Services.AddDbContext<AccountDbContext>((services, options) => options
        .UseNpgsql(builder.Configuration.GetConnectionString("Postgres"))
        .UseSnakeCaseNamingConvention()
        // Wakes the outbox publisher right after a transaction with outbox rows commits.
        .AddInterceptors(services.GetRequiredService<OutboxSignalInterceptor>()));

    // Redis balance cache (AccountCache). Optional at runtime: Redis down = reads go to Postgres.
    builder.Services.AddAccountCache(builder.Configuration);

    builder.Services.AddKafkaOptions(builder.Configuration);
    // Events are written to outbox_messages in the handler's transaction; OutboxPublisher sends them.
    builder.Services.AddOutbox<AccountDbContext>();
    builder.Services.AddInbox<AccountDbContext>();
    // One line per consumed topic: a consumer of <topic> plus a retry consumer of <topic>.retry, same handler
    // (failures: in-place retries -> <topic>.retry rounds -> <topic>.dlq, see ADR 0004 and Kafka:Retry).
    builder.Services.AddKafkaConsumer<TransferRequested, TransferRequestedHandler>(ConsumerGroups.Service);
    builder.Services.AddKafkaConsumer<CreditRequested, CreditRequestedHandler>(ConsumerGroups.Service);
    builder.Services.AddKafkaConsumer<RefundRequested, RefundRequestedHandler>(ConsumerGroups.Service);

    // EXPERIMENT-ONLY switches (all unset by default), see ExperimentOptions.
    builder.Services.Configure<ExperimentOptions>(builder.Configuration.GetSection(ExperimentOptions.SectionName));

    var app = builder.Build();

    // Local dev convenience: apply pending migrations and seed demo accounts at startup.
    // In production you would run migrations as a separate deployment step (dotnet ef database update
    // or a migration bundle), not from every app instance at the same time.
    // Several instances on one host (PLAN 10.1, e.g. `dotnet run --project src/AccountService --no-launch-profile
    // --urls http://localhost:5012`) may start at the same time against the same account_db. That is safe:
    // - MigrateAsync takes a database-wide migration lock (EF Core 9+), so one instance applies the migrations and the
    //   others wait, then find nothing pending;
    // - DemoAccounts.SeedAsync uses INSERT ... ON CONFLICT DO NOTHING;
    // - the outbox publishers use FOR UPDATE SKIP LOCKED and the consumers join the same groups (partitions are split);
    // - only the HTTP port must differ (--urls overrides "Urls" from appsettings.json).
    // On a brand-new database EF logs one "Failed executing DbCommand ... __EFMigrationsHistory" ERR per instance: that is
    // EF probing for the history table before creating it, not a failure. Build once and start the instances with
    // --no-build, otherwise parallel `dotnet run` builds fight over the same obj/ folder.
    await using (var scope = app.Services.CreateAsyncScope())
    {
        var db = scope.ServiceProvider.GetRequiredService<AccountDbContext>();
        await db.Database.MigrateAsync();
        await DemoAccounts.SeedAsync(db);
    }

    // Make experiment flags impossible to miss in the log: they deliberately break the service.
    foreach (var flag in app.Services.GetRequiredService<IOptions<ExperimentOptions>>().Value.DescribeActiveFlags())
    {
        app.Logger.LogWarning("EXPERIMENT FLAG ON: {Flag}", flag);
    }

    app.UseSerilogRequestLogging();

    app.MapGet("/health", () => Results.Ok(new { status = "OK", service = "AccountService" }));
    app.MapAccountEndpoints();

    var kafka = app.Services.GetRequiredService<IOptions<KafkaOptions>>().Value;
    app.Logger.LogInformation("Kafka: {BootstrapServers}, clientId={ClientId}", kafka.BootstrapServers, kafka.ClientId);

    await app.RunAsync();
    return 0;
}
// HostAbortedException is thrown on purpose when EF Core tooling (dotnet ef) builds the host
// to discover the DbContext and then stops it. That is not a crash, so let it pass.
catch (Exception ex) when (ex is not HostAbortedException)
{
    Log.Fatal(ex, "AccountService terminated unexpectedly");
    return 1; // non-zero exit code so scripts / docker see the failure
}
finally
{
    await Log.CloseAndFlushAsync();
}
