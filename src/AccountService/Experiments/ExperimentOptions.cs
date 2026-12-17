namespace TransferMoney.AccountService.Experiments;

/// <summary>
/// EXPERIMENT-ONLY switches (section <c>Experiments</c>) used to demonstrate failure handling (docs/PLAN.md section 10).
/// All unset by default; never set them outside a local experiment.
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
}
