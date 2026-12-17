using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Storage.ValueConversion;
using TransferMoney.Shared.Inbox;
using TransferMoney.Shared.Outbox;

namespace TransferMoney.AccountService.Data;

/// <summary>EF Core context for <c>account_db</c>. Table and column names are snake_case (UseSnakeCaseNamingConvention).</summary>
public sealed class AccountDbContext(DbContextOptions<AccountDbContext> options) : DbContext(options)
{
    public DbSet<Account> Accounts => Set<Account>();

    public DbSet<LedgerEntry> LedgerEntries => Set<LedgerEntry>();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.Entity<Account>(account =>
        {
            account.ToTable("accounts", t =>
            {
                // ADR 0002 layer 3: a negative balance is a bug, the DB refuses it whatever the code does.
                t.HasCheckConstraint("ck_accounts_balance_non_negative", "balance >= 0");
                t.HasCheckConstraint("ck_accounts_status", "status IN ('ACTIVE', 'LOCKED', 'CLOSED')");
            });
            account.Property(a => a.OwnerName).HasMaxLength(200);
            account.Property(a => a.Balance).HasPrecision(18, 2);
            account.Property(a => a.Status).HasConversion(UpperCaseEnum<AccountStatus>()).HasMaxLength(16);
            account.Property(a => a.UpdatedAt).HasDefaultValueSql("now()");
        });

        modelBuilder.Entity<LedgerEntry>(entry =>
        {
            entry.ToTable("ledger_entries", t =>
                t.HasCheckConstraint("ck_ledger_entries_type", "type IN ('DEBIT', 'CREDIT', 'REFUND')"));
            entry.Property(e => e.Amount).HasPrecision(18, 2);
            entry.Property(e => e.Type).HasConversion(UpperCaseEnum<LedgerEntryType>()).HasMaxLength(16);
            entry.Property(e => e.CreatedAt).HasDefaultValueSql("now()");

            // ADR 0002 layer 2: a transfer can debit, credit and refund at most once each. A second
            // insert for the same (transfer_id, type) fails with 23505, even if the same command arrives
            // twice with different eventIds.
            entry.HasIndex(e => new { e.TransferId, e.Type }).IsUnique();
            entry.HasIndex(e => new { e.AccountId, e.CreatedAt });

            entry.HasOne<Account>().WithMany().HasForeignKey(e => e.AccountId).OnDelete(DeleteBehavior.Restrict);
        });

        // Phase 3: outbox_messages (events to publish) and processed_messages (idempotent consumers).
        modelBuilder.AddOutbox();
        modelBuilder.AddInbox();
    }

    /// <summary>Stores an enum as upper-case text (Active -> "ACTIVE"), matching the status values in docs/PLAN.md.</summary>
    private static ValueConverter<TEnum, string> UpperCaseEnum<TEnum>() where TEnum : struct, Enum =>
        new(v => v.ToString().ToUpperInvariant(), v => Enum.Parse<TEnum>(v, true));
}
