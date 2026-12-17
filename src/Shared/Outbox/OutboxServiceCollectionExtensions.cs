using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using TransferMoney.Shared.Kafka;

namespace TransferMoney.Shared.Outbox;

public static class OutboxServiceCollectionExtensions
{
    /// <summary>
    /// Registers the transactional outbox for <typeparamref name="TDbContext"/>: scoped <see cref="IOutbox"/>,
    /// the <see cref="OutboxSignal"/> + <see cref="OutboxSignalInterceptor"/> and the
    /// <see cref="OutboxPublisher{TDbContext}"/> background service (plus the Kafka producer it uses).
    /// Requires <see cref="KafkaServiceCollectionExtensions.AddKafkaOptions"/>.
    /// </summary>
    /// <remarks>
    /// The DbContext must call <c>modelBuilder.AddOutbox()</c> and should register the interceptor:
    /// <code>
    /// services.AddDbContext&lt;AccountDbContext&gt;((sp, o) => o.UseNpgsql(cs).UseSnakeCaseNamingConvention()
    ///     .AddInterceptors(sp.GetRequiredService&lt;OutboxSignalInterceptor&gt;()));
    /// services.AddOutbox&lt;AccountDbContext&gt;();
    /// </code>
    /// </remarks>
    public static IServiceCollection AddOutbox<TDbContext>(this IServiceCollection services)
        where TDbContext : DbContext
    {
        services.AddKafkaPublisher();
        services.TryAddSingleton<OutboxSignal>();
        services.TryAddSingleton<OutboxSignalInterceptor>();
        services.TryAddScoped<IOutbox, EfOutbox<TDbContext>>();
        services.AddHostedService<OutboxPublisher<TDbContext>>();
        return services;
    }
}
