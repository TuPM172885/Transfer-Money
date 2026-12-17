namespace TransferMoney.AccountService.Consumers;

/// <summary>
/// Checks the amount and accounts of an incoming saga message before any balance is touched.
/// </summary>
/// <remarks>
/// Transfer Service validates the API request, but a consumer must not trust what is on a topic: anyone with
/// access to the cluster (a script, a bug, a replay of old data) can produce a message. Without this check a
/// "debit" of -100 would add money to the source, a negative credit would hit the balance CHECK constraint and
/// be retried forever (blocking the partition), and 1.234 would be silently rounded by numeric(18,2).
/// </remarks>
public static class MoneyMessageValidator
{
    // numeric(18,2): at most 16 digits before the decimal point.
    private const decimal MaxAmount = 9_999_999_999_999_999.99m;

    /// <returns>null if the message is valid, otherwise a short description of the problem (for the log).</returns>
    public static string? Validate(Guid fromAccountId, Guid toAccountId, decimal amount)
    {
        if (ValidateAmount(amount) is { } problem)
        {
            return problem;
        }

        if (fromAccountId == toAccountId)
        {
            return "source and destination account are the same";
        }

        return null;
    }

    /// <summary>Amount only (&gt; 0, at most 2 decimals, fits numeric(18,2)), e.g. for a refund.</summary>
    /// <returns>null if the amount is valid, otherwise a short description of the problem.</returns>
    public static string? ValidateAmount(decimal amount)
    {
        if (amount <= 0)
        {
            return $"amount must be > 0 (was {amount})";
        }

        if (decimal.Round(amount, 2) != amount)
        {
            return $"amount must have at most 2 decimal places (was {amount})";
        }

        if (amount > MaxAmount)
        {
            return $"amount does not fit numeric(18,2) (was {amount})";
        }

        return null;
    }
}
