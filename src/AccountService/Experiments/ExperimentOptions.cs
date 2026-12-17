using Microsoft.Extensions.Options;

namespace TransferMoney.AccountService.Experiments;

/// <summary>
/// EXPERIMENT-ONLY switches (section <c>Experiments</c>) used to demonstrate failure handling (docs/PLAN.md section 10).
/// All off/unset by default; never set them outside a local experiment. Set them from the shell with the usual
/// <c>__</c> separator, e.g. <c>Experiments__ConsumerDelayMs=500</c>. Every flag that is on is logged as a Warning
/// ("EXPERIMENT FLAG ON: ...") at startup, see <see cref="DescribeActiveFlags"/>.
/// </summary>
public sealed class ExperimentOptions
{
    public const string SectionName = "Experiments";

    /// <summary>
    /// EXPERIMENT ONLY. When set, every <c>CreditRequested</c> whose destination is this account makes the handler throw a
    /// plain exception (a simulated transient bug), so the message walks the whole retry path of ADR 0004: in-place
    /// retries → <c>account.credit-requested.retry</c> rounds → <c>account.credit-requested.dlq</c>. The transfer stays
    /// <c>DEBITED</c>. Restart without the flag and replay the DLQ (<c>tools/DlqReplay</c>) to complete it.
    /// Example: <c>Experiments__FailCreditForAccountId=22222222-2222-2222-2222-222222222222</c>.
    /// </summary>
    public Guid? FailCreditForAccountId { get; set; }

    /// <summary>
    /// EXPERIMENT ONLY (PLAN 10.5, permanent failure). When set, every <c>TransferRequested</c> whose
    /// <c>fromAccountId</c> is this account makes the debit handler throw <see cref="InvalidOperationException"/>
    /// (classified as transient), so the message goes through in-place retries → <c>transfer.requested.retry</c>
    /// rounds (<c>x-retry-count</c> 1→2→3) → <c>transfer.requested.dlq</c>. Nothing is written (the throw happens before
    /// the transaction), so after restarting without the flag a DLQ replay (<c>tools/DlqReplay</c>) succeeds.
    /// Example: <c>Experiments__ThrowInDebitForAccountId=11111111-1111-1111-1111-111111111111</c>.
    /// </summary>
    public Guid? ThrowInDebitForAccountId { get; set; }

    /// <summary>
    /// EXPERIMENT ONLY (PLAN 10.3 variant C). When true, debit/credit/refund use a naive read-modify-write
    /// (<see cref="UnsafeBalanceCommands"/>): read the balance into C#, wait <see cref="UnsafeDelayMs"/>, write the new
    /// absolute balance. No conditional UPDATE, no row lock, so a concurrent debit and credit of the same account
    /// lose one of the two changes (the ledger no longer matches the balance). Idempotency (inbox, ledger unique key)
    /// still works; only concurrency is broken. Example: <c>Experiments__UnsafeReadModifyWrite=true</c>.
    /// </summary>
    public bool UnsafeReadModifyWrite { get; set; }

    /// <summary>
    /// Pause between the read and the write of <see cref="UnsafeReadModifyWrite"/>, in milliseconds. A wider window makes
    /// the lost update easy to reproduce. Ignored when <see cref="UnsafeReadModifyWrite"/> is false.
    /// Example: <c>Experiments__UnsafeDelayMs=50</c>.
    /// </summary>
    public int UnsafeDelayMs { get; set; } = 20;

    /// <summary>
    /// EXPERIMENT ONLY (PLAN 10.7). Every Account Service handler sleeps this long before it does anything, so the
    /// consumers fall behind and the consumer lag becomes visible in Kafka UI. 0 = off.
    /// Example: <c>Experiments__ConsumerDelayMs=500</c>.
    /// </summary>
    public int ConsumerDelayMs { get; set; }

    /// <summary>
    /// Returns a description of the first invalid setting, or null when all settings are valid. Checked at startup
    /// (<see cref="ExperimentOptionsValidator"/>, ValidateOnStart), so a negative delay stops the service with a clear
    /// error instead of being silently ignored.
    /// </summary>
    public string? Validate()
    {
        if (ConsumerDelayMs < 0)
        {
            return $"Experiments:ConsumerDelayMs must be >= 0 (got {ConsumerDelayMs}).";
        }

        if (UnsafeDelayMs < 0)
        {
            return $"Experiments:UnsafeDelayMs must be >= 0 (got {UnsafeDelayMs}).";
        }

        return null;
    }

    /// <summary>Human-readable list of the flags that are on, logged as Warnings at startup.</summary>
    public IEnumerable<string> DescribeActiveFlags()
    {
        if (FailCreditForAccountId is { } failCredit)
        {
            yield return $"FailCreditForAccountId={failCredit} (every credit to this account throws -> retry -> DLQ)";
        }

        if (ThrowInDebitForAccountId is { } throwDebit)
        {
            yield return $"ThrowInDebitForAccountId={throwDebit} (every debit from this account throws -> retry -> DLQ)";
        }

        if (UnsafeReadModifyWrite)
        {
            yield return $"UnsafeReadModifyWrite=true, UnsafeDelayMs={UnsafeDelayMs} (balances use read-modify-write: LOST UPDATES possible)";
        }

        if (ConsumerDelayMs > 0)
        {
            yield return $"ConsumerDelayMs={ConsumerDelayMs} (every handler sleeps before processing: consumer lag)";
        }
    }

    /// <summary>The <see cref="ConsumerDelayMs"/> pause; returns immediately when the flag is off.</summary>
    public Task DelayConsumerAsync(CancellationToken ct) =>
        ConsumerDelayMs > 0 ? Task.Delay(ConsumerDelayMs, ct) : Task.CompletedTask;
}

/// <summary>Startup validation of <see cref="ExperimentOptions"/> (registered with ValidateOnStart in Program.cs).</summary>
public sealed class ExperimentOptionsValidator : IValidateOptions<ExperimentOptions>
{
    public ValidateOptionsResult Validate(string? name, ExperimentOptions options) =>
        options.Validate() is { } error ? ValidateOptionsResult.Fail(error) : ValidateOptionsResult.Success;
}
