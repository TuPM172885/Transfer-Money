namespace TransferMoney.AccountService.Consumers;

/// <summary>
/// Values of <c>AccountDebitFailed.reason</c>, also used for <c>AccountCreditFailed.reason</c> /
/// <c>RefundRequested.reason</c> / <c>AccountRefunded.reason</c> (ADR 0004 section 1). Shown to the user as the transfer's
/// failure reason.
/// </summary>
public static class DebitFailureReasons
{
    public const string AccountNotFound = "ACCOUNT_NOT_FOUND";
    public const string AccountNotActive = "ACCOUNT_NOT_ACTIVE";
    public const string InsufficientFunds = "INSUFFICIENT_FUNDS";

    /// <summary>The message itself is invalid (amount &lt;= 0, more than 2 decimals, too large, or from = to).</summary>
    public const string InvalidRequest = "INVALID_REQUEST";
}
