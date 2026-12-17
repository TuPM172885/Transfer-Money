using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;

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

    /// <summary>Reads <see cref="KafkaOptions"/> without DI, e.g. in a console app.</summary>
    public static KafkaOptions GetKafkaOptions(this IConfiguration configuration) =>
        configuration.GetSection(KafkaOptions.SectionName).Get<KafkaOptions>() ?? new KafkaOptions();
}
