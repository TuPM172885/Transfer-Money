using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;

namespace TransferMoney.Shared.Kafka;

public static class KafkaServiceCollectionExtensions
{
    /// <summary>
    /// Binds <see cref="KafkaOptions"/> from the "Kafka" section and fails at startup
    /// (not at the first message) if BootstrapServers is missing.
    /// Inject it as <c>IOptions&lt;KafkaOptions&gt;</c>.
    /// </summary>
    public static IServiceCollection AddKafkaOptions(this IServiceCollection services, IConfiguration configuration)
    {
        services.AddOptions<KafkaOptions>()
            .Bind(configuration.GetSection(KafkaOptions.SectionName))
            .Validate(o => !string.IsNullOrWhiteSpace(o.BootstrapServers),
                $"{KafkaOptions.SectionName}:BootstrapServers is required.")
            .ValidateOnStart();

        return services;
    }

    /// <summary>
    /// Registers <see cref="IEventPublisher"/> and <see cref="IRawKafkaProducer"/>, both backed by the same
    /// singleton <see cref="KafkaEventPublisher"/> (one producer per process). Requires <see cref="AddKafkaOptions"/>.
    /// </summary>
    public static IServiceCollection AddKafkaPublisher(this IServiceCollection services)
    {
        services.TryAddSingleton<KafkaEventPublisher>();
        services.TryAddSingleton<IEventPublisher>(sp => sp.GetRequiredService<KafkaEventPublisher>());
        services.TryAddSingleton<IRawKafkaProducer>(sp => sp.GetRequiredService<KafkaEventPublisher>());
        return services;
    }

    /// <summary>
    /// Registers a consumer worker (a subclass of <see cref="KafkaConsumerWorker{TEvent}"/>) as a hosted
    /// service: it starts with the app and stops (leaving the consumer group) on shutdown.
    /// Requires <see cref="AddKafkaOptions"/>. Call once per worker.
    /// </summary>
    public static IServiceCollection AddKafkaConsumer<TWorker>(this IServiceCollection services)
        where TWorker : class, IHostedService
    {
        services.AddHostedService<TWorker>();
        return services;
    }

    /// <summary>Reads <see cref="KafkaOptions"/> without DI, e.g. in a console app.</summary>
    public static KafkaOptions GetKafkaOptions(this IConfiguration configuration) =>
        configuration.GetSection(KafkaOptions.SectionName).Get<KafkaOptions>() ?? new KafkaOptions();
}
