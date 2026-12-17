using Microsoft.EntityFrameworkCore;

namespace TransferMoney.AccountService.Data;

/// <summary>Demo accounts with fixed ids, so docs, scripts and the FE can refer to them.</summary>
public static class DemoAccounts
{
    public static readonly Guid Alice = Guid.Parse("11111111-1111-1111-1111-111111111111");
    public static readonly Guid Bob = Guid.Parse("22222222-2222-2222-2222-222222222222");
    public static readonly Guid Carol = Guid.Parse("33333333-3333-3333-3333-333333333333");

    /// <summary>LOCKED: debits and credits to it fail (phase 4 demo of debit-failed / credit-failed + refund).</summary>
    public static readonly Guid Dave = Guid.Parse("44444444-4444-4444-4444-444444444444");

    private static readonly (Guid Id, string Owner, decimal Balance, AccountStatus Status)[] Seed =
    [
        (Alice, "Alice", 1000.00m, AccountStatus.Active),
        (Bob, "Bob", 500.00m, AccountStatus.Active),
        (Carol, "Carol", 0.00m, AccountStatus.Active),
        (Dave, "Dave (locked)", 300.00m, AccountStatus.Locked),
    ];

    /// <summary>
    /// Inserts the demo accounts that do not exist yet. Idempotent: existing rows (and their balances
    /// after demo transfers) are left untouched, so restarting the service does not reset money.
    /// </summary>
    /// <remarks>
    /// One <c>INSERT ... ON CONFLICT (id) DO NOTHING</c> per account instead of "SELECT existing ids, then
    /// INSERT the rest": two instances starting at the same time could both see "missing" and the second
    /// INSERT would fail with a primary-key violation. ON CONFLICT is checked atomically by Postgres.
    /// </remarks>
    public static async Task SeedAsync(AccountDbContext db, CancellationToken ct = default)
    {
        foreach (var (id, owner, balance, status) in Seed)
        {
            // Interpolated values become SQL parameters (@p0, ...), not string concatenation.
            var statusText = status.ToString().ToUpperInvariant();
            await db.Database.ExecuteSqlInterpolatedAsync($"""
                INSERT INTO accounts (id, owner_name, balance, status, version, updated_at)
                VALUES ({id}, {owner}, {balance}, {statusText}, 0, now())
                ON CONFLICT (id) DO NOTHING
                """, ct);
        }
    }
}
