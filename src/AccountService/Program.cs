using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Options;
using Serilog;
using TransferMoney.AccountService.Api;
using TransferMoney.AccountService.Consumers;
using TransferMoney.AccountService.Data;
using TransferMoney.Shared.Inbox;
using TransferMoney.Shared.Kafka;
using TransferMoney.Shared.Outbox;

// Phase 3: account API + the two saga consumers (debit, credit), with the transactional outbox and an idempotent
// consumer (processed_messages). No refunds yet (phase 4), no Redis cache (phase 5).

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

    builder.Services.AddKafkaOptions(builder.Configuration);
    // Events are written to outbox_messages in the handler's transaction; OutboxPublisher sends them.
    builder.Services.AddOutbox<AccountDbContext>();
    builder.Services.AddInbox<AccountDbContext>();
    builder.Services.AddKafkaConsumer<TransferRequestedConsumer>();
    builder.Services.AddKafkaConsumer<CreditRequestedConsumer>();

    var app = builder.Build();

    // Local dev convenience: apply pending migrations and seed demo accounts at startup.
    // In production you would run migrations as a separate deployment step (dotnet ef database update
    // or a migration bundle), not from every app instance at the same time.
    await using (var scope = app.Services.CreateAsyncScope())
    {
        var db = scope.ServiceProvider.GetRequiredService<AccountDbContext>();
        await db.Database.MigrateAsync();
        await DemoAccounts.SeedAsync(db);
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
