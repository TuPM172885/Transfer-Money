using StackExchange.Redis;

namespace TransferMoney.AccountService.Caching;

public static class RedisSetup
{
    /// <summary>
    /// Registers one shared <see cref="IConnectionMultiplexer"/> (thread-safe, meant to be a singleton) and the cache.
    /// AbortOnConnectFail=false: the service starts even while Redis is down and reconnects in the background.
    /// Short timeouts so a dead Redis costs at most ~1s before we fall back to the DB.
    /// </summary>
    public static IServiceCollection AddAccountCache(this IServiceCollection services, IConfiguration configuration)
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
        services.AddSingleton<AccountCache>();
        return services;
    }
}
