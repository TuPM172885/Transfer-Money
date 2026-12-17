using System.Text;
using System.Text.Json;

namespace TransferMoney.Shared.Contracts;

/// <summary>Thrown when a payload's <c>eventType</c> is missing or not in <see cref="EventTypes"/>.</summary>
public sealed class UnknownEventTypeException(string? eventType)
    : Exception($"Unknown or missing eventType '{eventType ?? "<null>"}'.")
{
    public string? EventType { get; } = eventType;
}

/// <summary>
/// JSON (System.Text.Json, camelCase) for Kafka message values.
/// Deserialization failures throw (<see cref="JsonException"/> or <see cref="UnknownEventTypeException"/>);
/// consumers treat that as a poison message and send it to the DLQ. This includes a missing or empty
/// <c>eventId</c>, <c>occurredAt</c> or <c>correlationId</c> (validated in <see cref="IntegrationEvent"/>).
/// </summary>
public static class EventSerializer
{
    public static JsonSerializerOptions Options { get; } = new()
    {
        PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
        WriteIndented = false,
    };

    /// <summary>Serializes an event with its runtime type, so all fields (base + derived) are written.</summary>
    public static byte[] Serialize(IntegrationEvent evt) =>
        JsonSerializer.SerializeToUtf8Bytes(evt, evt.GetType(), Options);

    public static string SerializeToString(IntegrationEvent evt) =>
        JsonSerializer.Serialize(evt, evt.GetType(), Options);

    /// <summary>Reads <c>eventType</c> from the payload and deserializes to the matching record.</summary>
    public static IntegrationEvent Deserialize(ReadOnlyMemory<byte> utf8Json)
    {
        using var doc = JsonDocument.Parse(utf8Json);
        var root = doc.RootElement;

        string? eventType = null;
        if (root.ValueKind == JsonValueKind.Object &&
            root.TryGetProperty("eventType", out var typeElement) &&
            typeElement.ValueKind == JsonValueKind.String)
        {
            eventType = typeElement.GetString();
        }

        if (eventType is null || !EventTypes.TryGetClrType(eventType, out var clrType))
        {
            throw new UnknownEventTypeException(eventType);
        }

        return (IntegrationEvent)(root.Deserialize(clrType, Options)
            ?? throw new JsonException("Payload deserialized to null."));
    }

    public static IntegrationEvent Deserialize(string json) => Deserialize(Encoding.UTF8.GetBytes(json));

    /// <summary>Deserializes when the topic already tells you the type (one event type per topic).</summary>
    public static T Deserialize<T>(ReadOnlyMemory<byte> utf8Json) where T : IntegrationEvent =>
        Deserialize(utf8Json) as T
        ?? throw new JsonException($"Payload is not a {typeof(T).Name}.");

    /// <summary>Plain JSON helpers for non-event messages such as <see cref="HelloMessage"/>.</summary>
    public static byte[] SerializeMessage<T>(T message) => JsonSerializer.SerializeToUtf8Bytes(message, Options);

    public static T DeserializeMessage<T>(ReadOnlySpan<byte> utf8Json) =>
        JsonSerializer.Deserialize<T>(utf8Json, Options)
        ?? throw new JsonException("Payload deserialized to null.");
}
