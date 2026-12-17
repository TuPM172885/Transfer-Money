using System.Text.Json;
using System.Text.Json.Serialization;

namespace TransferMoney.Shared.Contracts;

/// <summary>
/// Base for every event published to Kafka. Serialized as flat JSON (no envelope), camelCase:
/// <c>{ "eventId", "eventType", "occurredAt", "correlationId", ...event fields }</c>.
/// </summary>
/// <remarks>
/// Two rules, on purpose (see docs/adr/0001-event-contracts.md section 2):
/// <list type="bullet">
/// <item>Creating an event in code: <see cref="EventId"/> and <see cref="OccurredAt"/> get fresh defaults,
/// so <c>new AccountDebited { CorrelationId = ..., ... }</c> is enough.</item>
/// <item>Reading an event from Kafka: the defaults are never used. <c>eventId</c>, <c>occurredAt</c> and
/// <c>correlationId</c> must be present and non-empty, otherwise deserialization throws
/// <see cref="JsonException"/> (poison message, goes to the DLQ). A missing <c>eventId</c> must not
/// silently become a new random id, or deduplication via <c>processed_messages</c> breaks on redelivery.</item>
/// </list>
/// </remarks>
public abstract record IntegrationEvent : IJsonOnDeserialized
{
    /// <summary>Unique per event. Consumers store it in <c>processed_messages</c> to drop duplicates.</summary>
    [JsonPropertyOrder(-4)]
    [JsonRequired]
    public Guid EventId { get; init; } = Guid.NewGuid();

    /// <summary>
    /// Stable name of the event, looked up in <see cref="EventTypes"/> (not taken from the CLR type name).
    /// Read-only: ignored on deserialization; <see cref="EventSerializer"/> uses it to pick the type.
    /// </summary>
    [JsonPropertyOrder(-3)]
    public string EventType => EventTypes.NameOf(GetType());

    [JsonPropertyOrder(-2)]
    [JsonRequired]
    public DateTimeOffset OccurredAt { get; init; } = DateTimeOffset.UtcNow;

    /// <summary>The transferId. Every event of one saga shares it.</summary>
    [JsonPropertyOrder(-1)]
    public required Guid CorrelationId { get; init; }

    /// <summary>
    /// Runs after System.Text.Json has filled the object. Presence of the fields is enforced by
    /// <see cref="JsonRequiredAttribute"/> / <c>required</c>; this rejects present-but-empty values.
    /// </summary>
    void IJsonOnDeserialized.OnDeserialized()
    {
        if (EventId == Guid.Empty)
        {
            throw new JsonException("eventId must not be an empty GUID.");
        }

        if (CorrelationId == Guid.Empty)
        {
            throw new JsonException("correlationId must not be an empty GUID.");
        }

        if (OccurredAt == default)
        {
            throw new JsonException("occurredAt must be set.");
        }
    }
}
