using Microsoft.EntityFrameworkCore;

namespace TransferMoney.AccountService.Data;

/// <summary>
/// The only code allowed to change a balance (ADR 0002).
/// </summary>
/// <remarks>
/// Why a conditional UPDATE instead of read-modify-write (load the entity, change Balance, SaveChanges)?
/// Debits, credits and refunds of one account arrive on three different topics, so they can run at the
/// same time, and even one partition can briefly be processed twice during a rebalance. With
/// read-modify-write, two handlers both read balance = 100 and both write their own result: one change
/// is lost ("lost update"). A single <c>UPDATE ... WHERE balance &gt;= @amount</c> is atomic in Postgres:
/// the row is locked, and a concurrent UPDATE waits and then re-checks the WHERE on the newest value.
/// Kafka keys only give ordering inside one partition; they do not protect the balance.
/// <para><c>updated_at</c> is set from the app's clock (<c>DateTimeOffset.UtcNow</c>), not the DB's <c>now()</c>.
/// Fine for a single local machine; with several hosts their clocks may differ slightly. It is informational only,
/// never used for ordering or concurrency (that is what <c>version</c> and the conditional WHERE are for).</para>
/// <para>Callers must validate the amount first (&gt; 0, 2 decimals): see <c>MoneyMessageValidator</c>.
/// A non-positive amount here is a bug and throws.</para>
/// </remarks>
public static class BalanceCommands
{
    /// <summary>
    /// <c>UPDATE accounts SET balance = balance - @amount, version = version + 1, updated_at = @now
    /// WHERE id = @id AND status = 'ACTIVE' AND balance &gt;= @amount</c>.
    /// </summary>
    /// <returns>true if the account was debited; false if it is missing, not active, or has too little money.</returns>
    public static async Task<bool> TryDebitAsync(this AccountDbContext db, Guid accountId, decimal amount, CancellationToken ct)
    {
        // A negative "debit" would add money: refuse it even if a caller forgot to validate.
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(amount);

        var rows = await db.Accounts
            .Where(a => a.Id == accountId && a.Status == AccountStatus.Active && a.Balance >= amount)
            .ExecuteUpdateAsync(s => s
                .SetProperty(a => a.Balance, a => a.Balance - amount)
                .SetProperty(a => a.Version, a => a.Version + 1)
                .SetProperty(a => a.UpdatedAt, DateTimeOffset.UtcNow), ct);
        return rows == 1;
    }

    /// <summary>
    /// <c>UPDATE accounts SET balance = balance + @amount, version = version + 1, updated_at = @now
    /// WHERE id = @id AND status = 'ACTIVE'</c>.
    /// </summary>
    /// <returns>true if the account was credited; false if it is missing or not active.</returns>
    public static async Task<bool> TryCreditAsync(this AccountDbContext db, Guid accountId, decimal amount, CancellationToken ct)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(amount);

        var rows = await db.Accounts
            .Where(a => a.Id == accountId && a.Status == AccountStatus.Active)
            .ExecuteUpdateAsync(s => s
                .SetProperty(a => a.Balance, a => a.Balance + amount)
                .SetProperty(a => a.Version, a => a.Version + 1)
                .SetProperty(a => a.UpdatedAt, DateTimeOffset.UtcNow), ct);
        return rows == 1;
    }

    /// <summary>
    /// Compensation: <c>UPDATE accounts SET balance = balance + @amount, version = version + 1, updated_at = @now
    /// WHERE id = @id</c> — <b>no status check</b> (ADR 0002 section 2): the money goes back to the source account
    /// even if it was locked after the debit.
    /// </summary>
    /// <returns>true if the account was credited back; false only if the account does not exist.</returns>
    public static async Task<bool> RefundAsync(this AccountDbContext db, Guid accountId, decimal amount, CancellationToken ct)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(amount);

        var rows = await db.Accounts
            .Where(a => a.Id == accountId)
            .ExecuteUpdateAsync(s => s
                .SetProperty(a => a.Balance, a => a.Balance + amount)
                .SetProperty(a => a.Version, a => a.Version + 1)
                .SetProperty(a => a.UpdatedAt, DateTimeOffset.UtcNow), ct);
        return rows == 1;
    }
}
