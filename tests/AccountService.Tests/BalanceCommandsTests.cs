using Microsoft.EntityFrameworkCore;
using Npgsql;
using TransferMoney.AccountService.Data;

namespace TransferMoney.AccountService.Tests;

[Collection(PostgresCollection.Name)]
[Trait("Category", "Integration")]
public class BalanceCommandsTests(PostgresFixture postgres)
{
    private static readonly CancellationToken Ct = CancellationToken.None;

    [Fact]
    public async Task Debit_succeeds_and_updates_balance_version_and_timestamp()
    {
        var test = await postgres.CreateDatabaseAsync();
        var id = await test.AddAccountAsync(100.00m);
        var before = await test.GetAsync(id);

        await using var db = test.NewContext();
        Assert.True(await db.TryDebitAsync(id, 30.25m, Ct));

        var after = await test.GetAsync(id);
        Assert.Equal(69.75m, after.Balance);
        Assert.Equal(before.Version + 1, after.Version);
        Assert.True(after.UpdatedAt >= before.UpdatedAt);
    }

    [Fact]
    public async Task Debit_of_exactly_the_balance_succeeds_and_leaves_zero()
    {
        var test = await postgres.CreateDatabaseAsync();
        var id = await test.AddAccountAsync(50.00m);

        await using var db = test.NewContext();
        Assert.True(await db.TryDebitAsync(id, 50.00m, Ct));
        Assert.Equal(0.00m, (await test.GetAsync(id)).Balance);
    }

    [Fact]
    public async Task Debit_with_insufficient_funds_fails_and_changes_nothing()
    {
        var test = await postgres.CreateDatabaseAsync();
        var id = await test.AddAccountAsync(10.00m);

        await using var db = test.NewContext();
        Assert.False(await db.TryDebitAsync(id, 10.01m, Ct));

        var acc = await test.GetAsync(id);
        Assert.Equal(10.00m, acc.Balance);
        Assert.Equal(0, acc.Version);
    }

    [Theory]
    [InlineData(AccountStatus.Locked)]
    [InlineData(AccountStatus.Closed)]
    public async Task Debit_and_credit_fail_when_account_is_not_active(AccountStatus status)
    {
        var test = await postgres.CreateDatabaseAsync();
        var id = await test.AddAccountAsync(100.00m, status);

        await using var db = test.NewContext();
        Assert.False(await db.TryDebitAsync(id, 1m, Ct));
        Assert.False(await db.TryCreditAsync(id, 1m, Ct));
        Assert.Equal(100.00m, (await test.GetAsync(id)).Balance);
    }

    [Fact]
    public async Task Debit_and_credit_fail_for_missing_account()
    {
        var test = await postgres.CreateDatabaseAsync();
        await using var db = test.NewContext();
        Assert.False(await db.TryDebitAsync(Guid.NewGuid(), 1m, Ct));
        Assert.False(await db.TryCreditAsync(Guid.NewGuid(), 1m, Ct));
    }

    [Fact]
    public async Task Credit_succeeds_and_increments_version()
    {
        var test = await postgres.CreateDatabaseAsync();
        var id = await test.AddAccountAsync(5.50m);

        await using var db = test.NewContext();
        Assert.True(await db.TryCreditAsync(id, 4.50m, Ct));

        var acc = await test.GetAsync(id);
        Assert.Equal(10.00m, acc.Balance);
        Assert.Equal(1, acc.Version);
    }

    [Fact]
    public async Task Check_constraint_rejects_negative_balance_even_with_raw_sql()
    {
        var test = await postgres.CreateDatabaseAsync();
        var id = await test.AddAccountAsync(10.00m);

        await using var db = test.NewContext();
        var ex = await Assert.ThrowsAsync<PostgresException>(() =>
            db.Database.ExecuteSqlRawAsync("UPDATE accounts SET balance = -0.01 WHERE id = {0}", id));
        Assert.Equal("23514", ex.SqlState);
        Assert.Equal("ck_accounts_balance_non_negative", ex.ConstraintName);
        Assert.Equal(10.00m, (await test.GetAsync(id)).Balance);
    }

    [Fact]
    public async Task Check_constraint_rejects_negative_balance_on_insert()
    {
        var test = await postgres.CreateDatabaseAsync();
        await using var db = test.NewContext();
        db.Accounts.Add(new Account { Id = Guid.NewGuid(), OwnerName = "neg", Balance = -1m, UpdatedAt = DateTimeOffset.UtcNow });
        var ex = await Assert.ThrowsAsync<DbUpdateException>(() => db.SaveChangesAsync());
        Assert.Equal("23514", Assert.IsType<PostgresException>(ex.InnerException).SqlState);
    }

    [Fact]
    public async Task Ledger_unique_index_raises_23505_and_is_detected_by_PostgresErrors()
    {
        var test = await postgres.CreateDatabaseAsync();
        var id = await test.AddAccountAsync(100m);
        var transferId = Guid.NewGuid();

        await using (var db = test.NewContext())
        {
            db.LedgerEntries.Add(new LedgerEntry { AccountId = id, TransferId = transferId, Amount = 10m, Type = LedgerEntryType.Debit });
            await db.SaveChangesAsync();
        }

        await using var dup = test.NewContext();
        dup.LedgerEntries.Add(new LedgerEntry { AccountId = id, TransferId = transferId, Amount = 10m, Type = LedgerEntryType.Debit });
        var ex = await Assert.ThrowsAsync<DbUpdateException>(() => dup.SaveChangesAsync());

        Assert.True(ex.IsUniqueViolation());
        Assert.Equal("23505", Assert.IsType<PostgresException>(ex.InnerException).SqlState);
    }

    [Fact]
    public async Task Ledger_allows_debit_credit_and_refund_of_the_same_transfer_once_each()
    {
        var test = await postgres.CreateDatabaseAsync();
        var id = await test.AddAccountAsync(100m);
        var transferId = Guid.NewGuid();

        await using var db = test.NewContext();
        foreach (var type in Enum.GetValues<LedgerEntryType>())
        {
            db.LedgerEntries.Add(new LedgerEntry { AccountId = id, TransferId = transferId, Amount = 1m, Type = type });
        }
        await db.SaveChangesAsync();
        Assert.Equal(3, await db.LedgerEntries.CountAsync(e => e.TransferId == transferId));
    }

    [Fact]
    public async Task Other_DbUpdateException_is_not_reported_as_unique_violation()
    {
        var test = await postgres.CreateDatabaseAsync();
        await using var db = test.NewContext();
        // FK violation (23503): ledger row for an account that does not exist.
        db.LedgerEntries.Add(new LedgerEntry { AccountId = Guid.NewGuid(), TransferId = Guid.NewGuid(), Amount = 1m, Type = LedgerEntryType.Debit });
        var ex = await Assert.ThrowsAsync<DbUpdateException>(() => db.SaveChangesAsync());
        Assert.False(ex.IsUniqueViolation());
    }

    // ---- Concurrency: the point of ADR 0002 ----

    [Fact]
    public async Task Fifty_parallel_debits_of_10_on_300_succeed_exactly_30_times_and_balance_never_goes_negative()
    {
        var test = await postgres.CreateDatabaseAsync();
        var id = await test.AddAccountAsync(300.00m);

        var gate = new TaskCompletionSource();
        var tasks = Enumerable.Range(0, 50).Select(_ => Task.Run(async () =>
        {
            await gate.Task;
            await using var db = test.NewContext();
            return await db.TryDebitAsync(id, 10.00m, Ct);
        })).ToArray();
        gate.SetResult();
        var results = await Task.WhenAll(tasks);

        Assert.Equal(30, results.Count(r => r));
        Assert.Equal(20, results.Count(r => !r));
        var acc = await test.GetAsync(id);
        Assert.Equal(0.00m, acc.Balance);
        Assert.Equal(30, acc.Version);
    }

    [Fact]
    public async Task Mixed_concurrent_debits_and_credits_give_the_exact_final_balance()
    {
        var test = await postgres.CreateDatabaseAsync();
        // Large enough that no debit can ever be rejected: the outcome is then fully deterministic.
        var id = await test.AddAccountAsync(1000.00m);

        var gate = new TaskCompletionSource();
        var tasks = new List<Task<bool>>();
        for (var i = 0; i < 40; i++)
        {
            tasks.Add(Task.Run(async () => { await gate.Task; await using var db = test.NewContext(); return await db.TryDebitAsync(id, 7.00m, Ct); }));
            tasks.Add(Task.Run(async () => { await gate.Task; await using var db = test.NewContext(); return await db.TryCreditAsync(id, 3.50m, Ct); }));
            tasks.Add(Task.Run(async () => { await gate.Task; await using var db = test.NewContext(); return await db.TryCreditAsync(id, 1.25m, Ct); }));
        }
        gate.SetResult();
        var results = await Task.WhenAll(tasks);

        Assert.All(results, Assert.True);
        // 1000 - 40*7.00 + 40*3.50 + 40*1.25 = 1000 - 280 + 140 + 50
        var acc = await test.GetAsync(id);
        Assert.Equal(910.00m, acc.Balance);
        Assert.Equal(120, acc.Version);
    }

    [Fact]
    public async Task Concurrent_debits_and_credits_near_zero_never_go_negative_and_balance_matches_successes()
    {
        var test = await postgres.CreateDatabaseAsync();
        var id = await test.AddAccountAsync(50.00m);

        var gate = new TaskCompletionSource();
        var debits = Enumerable.Range(0, 40).Select(_ => Task.Run(async () =>
        {
            await gate.Task;
            await using var db = test.NewContext();
            return await db.TryDebitAsync(id, 10.00m, Ct);
        })).ToArray();
        var credits = Enumerable.Range(0, 10).Select(_ => Task.Run(async () =>
        {
            await gate.Task;
            await using var db = test.NewContext();
            return await db.TryCreditAsync(id, 10.00m, Ct);
        })).ToArray();
        gate.SetResult();
        var debitResults = await Task.WhenAll(debits);
        await Task.WhenAll(credits);

        var succeeded = debitResults.Count(r => r);
        var acc = await test.GetAsync(id);
        // No exception from the CHECK constraint (we would have seen it) and money is conserved.
        Assert.Equal(50.00m + 10 * 10.00m - succeeded * 10.00m, acc.Balance);
        Assert.True(acc.Balance >= 0);
        Assert.InRange(succeeded, 5, 15);
    }

    [Fact]
    public async Task Parallel_duplicate_ledger_inserts_for_the_same_transfer_let_exactly_one_win()
    {
        var test = await postgres.CreateDatabaseAsync();
        var id = await test.AddAccountAsync(100m);
        var transferId = Guid.NewGuid();

        var gate = new TaskCompletionSource();
        var tasks = Enumerable.Range(0, 10).Select(_ => Task.Run(async () =>
        {
            await gate.Task;
            await using var db = test.NewContext();
            db.LedgerEntries.Add(new LedgerEntry { AccountId = id, TransferId = transferId, Amount = 1m, Type = LedgerEntryType.Debit });
            try { await db.SaveChangesAsync(); return true; }
            catch (DbUpdateException ex) when (ex.IsUniqueViolation()) { return false; }
        })).ToArray();
        gate.SetResult();
        var results = await Task.WhenAll(tasks);

        Assert.Equal(1, results.Count(r => r));
    }
}
