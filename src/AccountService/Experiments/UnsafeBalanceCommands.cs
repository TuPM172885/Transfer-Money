using Microsoft.EntityFrameworkCore;
using TransferMoney.AccountService.Data;

namespace TransferMoney.AccountService.Experiments;

/// <summary>
/// EXPERIMENT ONLY (PLAN 10.3 variant C, flag <c>Experiments:UnsafeReadModifyWrite</c>): the WRONG way to change a
/// balance, kept to show why <see cref="BalanceCommands"/> uses a conditional UPDATE (ADR 0002).
/// </summary>
/// <remarks>
/// Each method: 1) plain SELECT of the balance (no <c>FOR UPDATE</c>, so no row lock), 2) compute the new balance in
/// C#, 3) wait a little to widen the race window, 4) <c>UPDATE accounts SET balance = @newBalance</c> (an absolute
/// value, no condition on the old balance). A debit and a credit of the same account run on different topics at the
/// same time: both read 100, the debit writes 90, the credit writes 110 → the debit is lost, although its ledger row
/// exists. Same return values as the safe versions, so the handlers do not change otherwise.
/// </remarks>
public static class UnsafeBalanceCommands
{
    public static async Task<bool> UnsafeTryDebitAsync(this AccountDbContext db, Guid accountId, decimal amount, int delayMs, CancellationToken ct)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(amount);

        var account = await ReadAsync(db, accountId, ct);
        if (account is null || account.Status != AccountStatus.Active || account.Balance < amount)
        {
            return false;
        }

        return await WriteAsync(db, accountId, account.Balance - amount, account.Version + 1, delayMs, ct);
    }

    public static async Task<bool> UnsafeTryCreditAsync(this AccountDbContext db, Guid accountId, decimal amount, int delayMs, CancellationToken ct)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(amount);

        var account = await ReadAsync(db, accountId, ct);
        if (account is null || account.Status != AccountStatus.Active)
        {
            return false;
        }

        return await WriteAsync(db, accountId, account.Balance + amount, account.Version + 1, delayMs, ct);
    }

    /// <summary>Like <see cref="BalanceCommands.RefundAsync"/>: no status check.</summary>
    public static async Task<bool> UnsafeRefundAsync(this AccountDbContext db, Guid accountId, decimal amount, int delayMs, CancellationToken ct)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(amount);

        var account = await ReadAsync(db, accountId, ct);
        if (account is null)
        {
            return false;
        }

        return await WriteAsync(db, accountId, account.Balance + amount, account.Version + 1, delayMs, ct);
    }

    private sealed record Snapshot(decimal Balance, AccountStatus Status, int Version);

    private static Task<Snapshot?> ReadAsync(AccountDbContext db, Guid accountId, CancellationToken ct) =>
        db.Accounts.AsNoTracking()
            .Where(a => a.Id == accountId)
            .Select(a => new Snapshot(a.Balance, a.Status, a.Version))
            .SingleOrDefaultAsync(ct);

    private static async Task<bool> WriteAsync(
        AccountDbContext db, Guid accountId, decimal newBalance, int newVersion, int delayMs, CancellationToken ct)
    {
        // The race window: another handler can read the same old balance meanwhile.
        if (delayMs > 0)
        {
            await Task.Delay(delayMs, ct);
        }

        // Absolute write, no "balance = balance +/- amount" and no WHERE on the old value: last writer wins.
        var rows = await db.Accounts
            .Where(a => a.Id == accountId)
            .ExecuteUpdateAsync(s => s
                .SetProperty(a => a.Balance, newBalance)
                .SetProperty(a => a.Version, newVersion)
                .SetProperty(a => a.UpdatedAt, DateTimeOffset.UtcNow), ct);
        return rows == 1;
    }
}
