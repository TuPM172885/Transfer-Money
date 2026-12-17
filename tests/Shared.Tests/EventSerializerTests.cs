using System.Text.Json;
using TransferMoney.Shared.Contracts;

namespace TransferMoney.Shared.Tests;

public class EventSerializerTests
{
    private static readonly Guid A = Guid.Parse("11111111-1111-1111-1111-111111111111");
    private static readonly Guid B = Guid.Parse("22222222-2222-2222-2222-222222222222");
    private static readonly Guid T = Guid.Parse("33333333-3333-3333-3333-333333333333");

    private static IntegrationEvent Sample(string name, decimal amount = 100.50m) => name switch
    {
        EventTypes.TransferRequested => new TransferRequested { CorrelationId = T, FromAccountId = A, ToAccountId = B, Amount = amount },
        EventTypes.AccountDebited => new AccountDebited { CorrelationId = T, AccountId = A, Amount = amount },
        EventTypes.AccountDebitFailed => new AccountDebitFailed { CorrelationId = T, AccountId = A, Amount = amount, Reason = "insufficient" },
        EventTypes.CreditRequested => new CreditRequested { CorrelationId = T, FromAccountId = A, ToAccountId = B, Amount = amount },
        EventTypes.AccountCredited => new AccountCredited { CorrelationId = T, AccountId = B, Amount = amount },
        EventTypes.AccountCreditFailed => new AccountCreditFailed { CorrelationId = T, AccountId = B, FromAccountId = A, Amount = amount, Reason = "locked" },
        EventTypes.RefundRequested => new RefundRequested { CorrelationId = T, AccountId = A, Amount = amount, Reason = "credit failed" },
        EventTypes.AccountRefunded => new AccountRefunded { CorrelationId = T, AccountId = A, Amount = amount, Reason = "credit failed" },
        EventTypes.TransferCompleted => new TransferCompleted { CorrelationId = T, FromAccountId = A, ToAccountId = B, Amount = amount },
        EventTypes.TransferFailed => new TransferFailed { CorrelationId = T, FromAccountId = A, ToAccountId = B, Amount = amount, Reason = "x" },
        _ => throw new ArgumentOutOfRangeException(nameof(name), name, "Add a sample for the new event type."),
    };

    public static TheoryData<string> EventNames()
    {
        var data = new TheoryData<string>();
        foreach (var e in EventTypes.All) data.Add(e.Name);
        return data;
    }

    [Fact]
    public void Registry_covers_every_IntegrationEvent_subclass()
    {
        var subclasses = typeof(IntegrationEvent).Assembly.GetTypes()
            .Where(t => !t.IsAbstract && t.IsAssignableTo(typeof(IntegrationEvent)))
            .ToHashSet();
        Assert.Equal(subclasses, EventTypes.All.Select(e => e.ClrType).ToHashSet());
        Assert.Equal(EventTypes.All.Count, EventTypes.All.Select(e => e.Name).Distinct().Count());
    }

    [Theory]
    [MemberData(nameof(EventNames))]
    public void Roundtrip_returns_equal_event(string name)
    {
        var original = Sample(name);
        var back = EventSerializer.Deserialize(EventSerializer.Serialize(original));
        Assert.Equal(original.GetType(), back.GetType());
        Assert.Equal(original, back);
    }

    [Theory]
    [MemberData(nameof(EventNames))]
    public void Json_is_flat_camelCase_with_eventType(string name)
    {
        var json = EventSerializer.SerializeToString(Sample(name));
        using var doc = JsonDocument.Parse(json);
        var props = doc.RootElement.EnumerateObject().Select(p => p.Name).ToList();

        Assert.Equal(name, doc.RootElement.GetProperty("eventType").GetString());
        Assert.All(props, p => Assert.True(char.IsLower(p[0]), $"'{p}' is not camelCase"));
        foreach (var required in new[] { "eventId", "eventType", "occurredAt", "correlationId" })
        {
            Assert.Contains(required, props);
        }
        Assert.Equal(["eventId", "eventType", "occurredAt", "correlationId"], props.Take(4));
        Assert.Equal(JsonValueKind.Number, doc.RootElement.GetProperty("amount").ValueKind);
    }

    [Theory]
    [InlineData("100.50")]
    [InlineData("0.01")]
    [InlineData("999999999999.99")]
    [InlineData("0.10")]
    public void Decimal_amount_keeps_precision(string text)
    {
        var amount = decimal.Parse(text, System.Globalization.CultureInfo.InvariantCulture);
        var evt = new TransferRequested { CorrelationId = T, FromAccountId = A, ToAccountId = B, Amount = amount };
        var json = EventSerializer.SerializeToString(evt);

        Assert.Contains($"\"amount\":{text}", json);
        var back = Assert.IsType<TransferRequested>(EventSerializer.Deserialize(json));
        Assert.Equal(amount, back.Amount);
    }

    [Fact]
    public void Typed_deserialize_works_and_rejects_wrong_type()
    {
        var bytes = EventSerializer.Serialize(Sample(EventTypes.AccountDebited));
        Assert.IsType<AccountDebited>(EventSerializer.Deserialize<AccountDebited>(bytes));
        Assert.Throws<JsonException>(() => EventSerializer.Deserialize<AccountCredited>(bytes));
    }

    [Fact]
    public void EventId_and_OccurredAt_survive_roundtrip()
    {
        var evt = Sample(EventTypes.TransferRequested);
        var back = EventSerializer.Deserialize(EventSerializer.Serialize(evt));
        Assert.Equal(evt.EventId, back.EventId);
        Assert.Equal(evt.OccurredAt, back.OccurredAt);
        Assert.Equal(evt.CorrelationId, back.CorrelationId);
    }

    [Fact]
    public void Unknown_eventType_throws_UnknownEventTypeException()
    {
        var ex = Assert.Throws<UnknownEventTypeException>(() =>
            EventSerializer.Deserialize("""{"eventType":"Nope","correlationId":"33333333-3333-3333-3333-333333333333"}"""));
        Assert.Equal("Nope", ex.EventType);
    }

    [Theory]
    [InlineData("""{"correlationId":"33333333-3333-3333-3333-333333333333"}""")]
    [InlineData("""{"eventType":null}""")]
    [InlineData("""{"eventType":42}""")]
    [InlineData("[]")]
    [InlineData("\"str\"")]
    public void Missing_or_non_string_eventType_throws_UnknownEventTypeException(string json)
    {
        Assert.Throws<UnknownEventTypeException>(() => EventSerializer.Deserialize(json));
    }

    [Theory]
    [InlineData("not json")]
    [InlineData("{\"eventType\":")]
    [InlineData("")]
    public void Malformed_json_throws_JsonException(string json)
    {
        Assert.ThrowsAny<JsonException>(() => EventSerializer.Deserialize(json));
    }

    [Fact]
    public void Missing_required_field_throws_JsonException()
    {
        // TransferRequested without "amount".
        const string json = """
            {"eventId":"44444444-4444-4444-4444-444444444444","eventType":"TransferRequested",
             "occurredAt":"2026-01-01T00:00:00+00:00","correlationId":"33333333-3333-3333-3333-333333333333",
             "fromAccountId":"11111111-1111-1111-1111-111111111111","toAccountId":"22222222-2222-2222-2222-222222222222"}
            """;
        Assert.ThrowsAny<JsonException>(() => EventSerializer.Deserialize(json));
    }

    [Fact]
    public void Missing_correlationId_throws_JsonException()
    {
        const string json = """
            {"eventType":"AccountDebited","accountId":"11111111-1111-1111-1111-111111111111","amount":1}
            """;
        Assert.ThrowsAny<JsonException>(() => EventSerializer.Deserialize(json));
    }

    private const string EventIdText = "44444444-4444-4444-4444-444444444444";
    private const string CorrText = "33333333-3333-3333-3333-333333333333";

    private static string DebitedJson(string? eventId = $"\"{EventIdText}\"", string? occurredAt = "\"2026-01-01T00:00:00+00:00\"", string? correlationId = $"\"{CorrText}\"")
    {
        var parts = new List<string> { "\"eventType\":\"AccountDebited\"", "\"accountId\":\"11111111-1111-1111-1111-111111111111\"", "\"amount\":1" };
        if (eventId is not null) parts.Add($"\"eventId\":{eventId}");
        if (occurredAt is not null) parts.Add($"\"occurredAt\":{occurredAt}");
        if (correlationId is not null) parts.Add($"\"correlationId\":{correlationId}");
        return "{" + string.Join(",", parts) + "}";
    }

    [Fact]
    public void Valid_payload_deserializes()
    {
        var evt = Assert.IsType<AccountDebited>(EventSerializer.Deserialize(DebitedJson()));
        Assert.Equal(Guid.Parse(EventIdText), evt.EventId);
        Assert.Equal(Guid.Parse(CorrText), evt.CorrelationId);
    }

    [Fact]
    public void Valid_payload_keeps_given_eventId_on_every_deserialization()
    {
        // Original dedupe bug: a missing/ignored eventId became a fresh random id on each read.
        var json = DebitedJson();
        var first = EventSerializer.Deserialize(json);
        var second = EventSerializer.Deserialize(json);
        Assert.Equal(Guid.Parse(EventIdText), first.EventId);
        Assert.Equal(first.EventId, second.EventId);
    }

    [Fact]
    public void Missing_eventId_throws_JsonException() =>
        Assert.ThrowsAny<JsonException>(() => EventSerializer.Deserialize(DebitedJson(eventId: null)));

    [Fact]
    public void Missing_occurredAt_throws_JsonException() =>
        Assert.ThrowsAny<JsonException>(() => EventSerializer.Deserialize(DebitedJson(occurredAt: null)));

    [Fact]
    public void Missing_correlationId_with_other_fields_present_throws_JsonException() =>
        Assert.ThrowsAny<JsonException>(() => EventSerializer.Deserialize(DebitedJson(correlationId: null)));

    [Fact]
    public void Empty_guid_eventId_throws_JsonException() =>
        Assert.ThrowsAny<JsonException>(() => EventSerializer.Deserialize(DebitedJson(eventId: "\"00000000-0000-0000-0000-000000000000\"")));

    [Fact]
    public void Empty_guid_correlationId_throws_JsonException() =>
        Assert.ThrowsAny<JsonException>(() => EventSerializer.Deserialize(DebitedJson(correlationId: "\"00000000-0000-0000-0000-000000000000\"")));

    [Fact]
    public void Default_occurredAt_throws_JsonException() =>
        Assert.ThrowsAny<JsonException>(() => EventSerializer.Deserialize(DebitedJson(occurredAt: "\"0001-01-01T00:00:00+00:00\"")));

    [Fact]
    public void Null_eventId_throws_JsonException() =>
        Assert.ThrowsAny<JsonException>(() => EventSerializer.Deserialize(DebitedJson(eventId: "null")));

    [Fact]
    public void AccountRefunded_without_reason_throws_JsonException()
    {
        const string json = $$"""
            {"eventId":"{{EventIdText}}","eventType":"AccountRefunded","occurredAt":"2026-01-01T00:00:00+00:00",
             "correlationId":"{{CorrText}}","accountId":"11111111-1111-1111-1111-111111111111","amount":1}
            """;
        Assert.ThrowsAny<JsonException>(() => EventSerializer.Deserialize(json));
    }

    [Fact]
    public void Unknown_extra_fields_are_ignored()
    {
        var json = EventSerializer.SerializeToString(Sample(EventTypes.AccountDebited)).TrimEnd('}') + ",\"newField\":1}";
        Assert.IsType<AccountDebited>(EventSerializer.Deserialize(json));
    }

    [Fact]
    public void HelloMessage_roundtrip()
    {
        var msg = new HelloMessage(7, "hi", DateTimeOffset.Parse("2026-01-01T10:00:00+00:00"));
        var bytes = EventSerializer.SerializeMessage(msg);
        Assert.Contains("\"sequence\":7", System.Text.Encoding.UTF8.GetString(bytes));
        Assert.Equal(msg, EventSerializer.DeserializeMessage<HelloMessage>(bytes));
    }
}
