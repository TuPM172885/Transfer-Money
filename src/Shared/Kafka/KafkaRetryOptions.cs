namespace TransferMoney.Shared.Kafka;

/// <summary>
/// How often and how long a failing message is retried before it lands in the DLQ (ADR 0004 section 4).
/// Bound from the <c>Kafka:Retry</c> section, e.g.:
/// <code>
/// "Kafka": { "Retry": { "InPlaceAttempts": 3, "RetryDelays": [ "00:00:05", "00:00:30", "00:02:00" ] } }
/// </code>
/// Experiments shorten the delays from the shell: <c>Kafka__Retry__RetryDelays__0=00:00:02</c>.
/// </summary>
public sealed class KafkaRetryOptions
{
    /// <summary>The ADR 0004 delays of retry rounds 1, 2, 3.</summary>
    public static IReadOnlyList<TimeSpan> DefaultRetryDelays { get; } =
        [TimeSpan.FromSeconds(5), TimeSpan.FromSeconds(30), TimeSpan.FromMinutes(2)];

    /// <summary>
    /// Attempts on the original topic (first try included) before the message is copied to <c>&lt;topic&gt;.retry</c>.
    /// Between attempts the worker seeks back and waits 1 s, 2 s, 5 s... Default 3.
    /// </summary>
    public int InPlaceAttempts { get; set; } = 3;

    /// <summary>
    /// Delay before retry round 1, 2, 3, ... (<c>x-retry-not-before = now + delay</c>). The number of entries is the
    /// number of retry rounds; after the last round the message goes to <c>&lt;topic&gt;.dlq</c>.
    /// </summary>
    /// <remarks>
    /// Null by default on purpose: the configuration binder <b>appends</b> configured array items to an existing array,
    /// so a non-empty default here would turn "3 delays from appsettings" into 6. Missing entries fall back to
    /// <see cref="DefaultRetryDelays"/> index by index (setting only <c>RetryDelays:0</c> keeps rounds 2 and 3).
    /// </remarks>
    public TimeSpan[]? RetryDelays { get; set; }

    /// <summary>
    /// Number of retry rounds: the number of configured delays, but never fewer than the 3 defaults (a shorter list is
    /// filled up with <see cref="DefaultRetryDelays"/>; a longer list gives more rounds).
    /// </summary>
    public int RetryRounds => Math.Max(RetryDelays?.Length ?? 0, DefaultRetryDelays.Count);

    /// <summary>Delay before retry round <paramref name="round"/> (1-based).</summary>
    public TimeSpan GetRetryDelay(int round)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(round, 1);
        var index = round - 1;
        if (RetryDelays is { } configured && index < configured.Length)
        {
            return configured[index];
        }

        return DefaultRetryDelays[Math.Min(index, DefaultRetryDelays.Count - 1)];
    }

    /// <summary>Wait before in-place attempt number <paramref name="failedAttempts"/> + 1: 1 s, 2 s, then 5 s.</summary>
    public static TimeSpan GetInPlaceDelay(int failedAttempts) => failedAttempts switch
    {
        <= 1 => TimeSpan.FromSeconds(1),
        2 => TimeSpan.FromSeconds(2),
        _ => TimeSpan.FromSeconds(5),
    };
}
