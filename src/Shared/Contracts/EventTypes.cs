namespace TransferMoney.Shared.Contracts;

/// <summary>Registry entry: an event type name, its CLR type and the one topic it is published to.</summary>
public sealed record EventTypeInfo(string Name, Type ClrType, string Topic);

/// <summary>
/// Stable <c>eventType</c> names and the mapping eventType &lt;-&gt; CLR type &lt;-&gt; topic.
/// Names are part of the wire contract: renaming a C# class must not change them.
/// </summary>
public static class EventTypes
{
    public const string TransferRequested = "TransferRequested";
    public const string AccountDebited = "AccountDebited";
    public const string AccountDebitFailed = "AccountDebitFailed";
    public const string CreditRequested = "CreditRequested";
    public const string AccountCredited = "AccountCredited";
    public const string AccountCreditFailed = "AccountCreditFailed";
    public const string RefundRequested = "RefundRequested";
    public const string AccountRefunded = "AccountRefunded";
    public const string TransferCompleted = "TransferCompleted";
    public const string TransferFailed = "TransferFailed";

    public static IReadOnlyList<EventTypeInfo> All { get; } =
    [
        new(TransferRequested, typeof(TransferRequested), Topics.TransferRequested),
        new(AccountDebited, typeof(AccountDebited), Topics.AccountDebited),
        new(AccountDebitFailed, typeof(AccountDebitFailed), Topics.AccountDebitFailed),
        new(CreditRequested, typeof(CreditRequested), Topics.CreditRequested),
        new(AccountCredited, typeof(AccountCredited), Topics.AccountCredited),
        new(AccountCreditFailed, typeof(AccountCreditFailed), Topics.AccountCreditFailed),
        new(RefundRequested, typeof(RefundRequested), Topics.RefundRequested),
        new(AccountRefunded, typeof(AccountRefunded), Topics.AccountRefunded),
        new(TransferCompleted, typeof(TransferCompleted), Topics.TransferCompleted),
        new(TransferFailed, typeof(TransferFailed), Topics.TransferFailed),
    ];

    private static readonly Dictionary<string, EventTypeInfo> ByName = All.ToDictionary(e => e.Name);
    private static readonly Dictionary<Type, EventTypeInfo> ByClrType = All.ToDictionary(e => e.ClrType);

    /// <summary>Finds the CLR type for an <c>eventType</c> value; false if unknown.</summary>
    public static bool TryGetClrType(string eventType, out Type clrType)
    {
        if (ByName.TryGetValue(eventType, out var info))
        {
            clrType = info.ClrType;
            return true;
        }

        clrType = typeof(void);
        return false;
    }

    /// <summary>The <c>eventType</c> name of a registered event CLR type.</summary>
    public static string NameOf(Type clrType) =>
        ByClrType.TryGetValue(clrType, out var info)
            ? info.Name
            : throw new InvalidOperationException($"{clrType.Name} is not registered in EventTypes.All.");

    /// <summary>The topic an event is published to.</summary>
    public static string TopicOf(IntegrationEvent evt) => ByClrType[evt.GetType()].Topic;
}
