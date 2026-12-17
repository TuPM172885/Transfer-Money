using Microsoft.Extensions.Options;
using Serilog;
using TransferMoney.Shared.Kafka;

// Phase 1 skeleton: config, logging and a health endpoint only. Business logic comes in phase 2+.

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

    var app = builder.Build();

    app.UseSerilogRequestLogging();

    app.MapGet("/health", () => Results.Ok(new { status = "OK", service = "NotificationService" }));

    var kafka = app.Services.GetRequiredService<IOptions<KafkaOptions>>().Value;
    app.Logger.LogInformation("Kafka: {BootstrapServers}, clientId={ClientId}, groupId={GroupId}",
        kafka.BootstrapServers, kafka.ClientId, kafka.GroupId);

    app.Run();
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
