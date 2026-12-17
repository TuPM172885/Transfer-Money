using StackExchange.Redis;

namespace TransferMoney.TransferService.Idempotency;

public static class RedisSetup
{
    /// <summary>
    /// Registers one shared <see cref="IConnectionMultiplexer"/> (it is thread-safe and meant to be a singleton).
    /// AbortOnConnectFail=false: the service starts even while Redis is down and reconnects in the background;
    /// commands fail fast meanwhile (short timeouts), and the endpoint turns that into 503.
    /// </summary>
    public static IServiceCollection AddRedis(this IServiceCollection services, IConfiguration configuration)
    {
        var options = ConfigurationOptions.Parse(
            configuration.GetConnectionString("Redis") ?? throw new InvalidOperationException("ConnectionStrings:Redis is missing."));
        options.AbortOnConnectFail = false;
        options.ConnectTimeout = 2000;
        options.SyncTimeout = 1000;
        options.AsyncTimeout = 1000;
        // While disconnected, fail commands at once instead of queueing them until the timeout (the default backlog).
        options.BacklogPolicy = BacklogPolicy.FailFast;

        services.AddSingleton<IConnectionMultiplexer>(_ => ConnectionMultiplexer.Connect(options));
        services.AddSingleton<IdempotencyStore>();
        return services;
    }
}
