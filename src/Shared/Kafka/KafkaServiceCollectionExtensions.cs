using Confluent.Kafka;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using TransferMoney.Shared.Contracts;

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
            .Validate(o => o.Retry.InPlaceAttempts >= 1,
                $"{KafkaOptions.SectionName}:Retry:InPlaceAttempts must be >= 1.")
            .Validate(o => o.Retry.RetryDelays is null || o.Retry.RetryDelays.All(d => d >= TimeSpan.Zero),
                $"{KafkaOptions.SectionName}:Retry:RetryDelays must not be negative.")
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
    /// Registers one consumer of <typeparamref name="TEvent"/>'s topic: the scoped <typeparamref name="THandler"/>, a
    /// <see cref="KafkaConsumerWorker{TEvent}"/> for the original topic and its twin <see cref="KafkaRetryWorker{TEvent}"/>
    /// for <c>&lt;topic&gt;.retry</c> (ADR 0004). Two hosted services, two consumer groups:
    /// <c>&lt;service&gt;.&lt;topic&gt;</c> and <c>&lt;service&gt;.&lt;topic&gt;-retry</c>.
    /// Requires <see cref="AddKafkaOptions"/>.
    /// </summary>
    /// <example><c>builder.Services.AddKafkaConsumer&lt;CreditRequested, CreditRequestedHandler&gt;("account-service");</c></example>
    /// <param name="services">The service collection.</param>
    /// <param name="service">Service part of the group ids, e.g. <c>account-service</c>.</param>
    /// <param name="autoOffsetReset">Where to start when the group has no committed offset yet. Leave null for the
    /// project default (Earliest: a new group reads the whole topic). Pass <see cref="AutoOffsetReset.Latest"/> for
    /// consumers that only care about what happens from now on (e.g. live notifications).</param>
    /// <typeparam name="TEvent">Event type; its topic comes from <see cref="EventTypes"/> (one event type per topic).</typeparam>
    /// <typeparam name="THandler">Business logic, shared by both workers.</typeparam>
    public static IServiceCollection AddKafkaConsumer<TEvent, THandler>(
        this IServiceCollection services, string service, AutoOffsetReset? autoOffsetReset = null)
        where TEvent : IntegrationEvent
        where THandler : class, IKafkaHandler<TEvent>
    {
        var topic = EventTypes.All.Single(e => e.ClrType == typeof(TEvent)).Topic;
        var registration = new KafkaConsumerRegistration(service, topic, typeof(THandler), autoOffsetReset);

        services.AddKafkaPublisher(); // the workers copy failed messages to .retry / .dlq with the shared producer
        services.TryAddScoped<THandler>();

        // AddSingleton<IHostedService>(factory) rather than AddHostedService: the latter de-duplicates by
        // implementation type, and every worker needs its own registration object.
        services.AddSingleton<IHostedService>(sp =>
            ActivatorUtilities.CreateInstance<KafkaConsumerWorker<TEvent>>(sp, registration));
        services.AddSingleton<IHostedService>(sp =>
            ActivatorUtilities.CreateInstance<KafkaRetryWorker<TEvent>>(sp, registration));
        return services;
    }

    /// <summary>Reads <see cref="KafkaOptions"/> without DI, e.g. in a console app.</summary>
    public static KafkaOptions GetKafkaOptions(this IConfiguration configuration) =>
        configuration.GetSection(KafkaOptions.SectionName).Get<KafkaOptions>() ?? new KafkaOptions();
}
