using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Options;
using Serilog;
using TransferMoney.Shared.Inbox;
using TransferMoney.Shared.Kafka;
using TransferMoney.Shared.Outbox;
using TransferMoney.TransferService.Api;
using TransferMoney.TransferService.Consumers;
using TransferMoney.TransferService.Data;
using TransferMoney.TransferService.Saga;

// Phase 3: REST API + saga state machine driven by Account Service events, with the transactional outbox
// and an idempotent consumer (processed_messages). No Redis idempotency key yet (phase 5).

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

    builder.Services.AddKafkaOptions(builder.Configuration);
    // Events are written to outbox_messages in the same transaction as the transfer; OutboxPublisher sends them.
    builder.Services.AddOutbox<TransferDbContext>();
    builder.Services.AddInbox<TransferDbContext>();

    // One consumer per Account Service result topic, each in its own group (ConsumerGroupNames.For).
    builder.Services.AddScoped<TransferEventHandler>();
    builder.Services.AddKafkaConsumer<AccountDebitedConsumer>();
    builder.Services.AddKafkaConsumer<AccountDebitFailedConsumer>();
    builder.Services.AddKafkaConsumer<AccountCreditedConsumer>();
    builder.Services.AddKafkaConsumer<AccountCreditFailedConsumer>();
    builder.Services.AddKafkaConsumer<AccountRefundedConsumer>();

    var app = builder.Build();

    // Local dev convenience: create transfer_db and apply pending migrations at startup.
    // In production you would run migrations as a separate deployment step instead.
    // Runs before app.Run(), i.e. before the consumers start, so they never see a missing table.
    await using (var scope = app.Services.CreateAsyncScope())
    {
        await scope.ServiceProvider.GetRequiredService<TransferDbContext>().Database.MigrateAsync();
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
