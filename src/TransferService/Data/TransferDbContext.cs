using Microsoft.EntityFrameworkCore;
using TransferMoney.Shared.Inbox;
using TransferMoney.Shared.Outbox;
using TransferMoney.TransferService.Domain;

namespace TransferMoney.TransferService.Data;

/// <summary>
/// EF Core context for transfer_db. Table and column names are snake_case
/// (UseSnakeCaseNamingConvention in Program.cs), e.g. <c>Transfer.FromAccountId</c> -> <c>from_account_id</c>.
/// Also holds outbox_messages and processed_messages (phase 3, mapped by <c>AddOutbox</c> / <c>AddInbox</c>).
/// </summary>
public sealed class TransferDbContext(DbContextOptions<TransferDbContext> options) : DbContext(options)
{
    public DbSet<Transfer> Transfers => Set<Transfer>();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.Entity<Transfer>(e =>
        {
            e.ToTable("transfers", t =>
            {
                t.HasCheckConstraint("ck_transfers_amount_positive", "amount > 0");
                // The API rejects this already; the constraint keeps hand-written SQL / future code honest.
                t.HasCheckConstraint("ck_transfers_from_to_different", "from_account_id <> to_account_id");
                t.HasCheckConstraint("ck_transfers_status",
                    $"status IN ('{TransferStatusNames.Pending}', '{TransferStatusNames.Debited}', " +
                    $"'{TransferStatusNames.Refunding}', '{TransferStatusNames.Completed}', '{TransferStatusNames.Failed}')");
            });

            e.HasKey(t => t.Id);
            // The id is generated in C# (Guid.CreateVersion7) so it can be returned and used as the Kafka key
            // before the row is saved.
            e.Property(t => t.Id).ValueGeneratedNever();

            e.Property(t => t.Amount).HasPrecision(18, 2);

            // Stored as readable text (PENDING, ...) instead of an int, so SQL queries and Kafka UI match.
            e.Property(t => t.Status)
                .HasConversion(s => s.ToName(), s => TransferStatusNames.Parse(s))
                .HasColumnType("text");

            e.Property(t => t.FailureReason).HasColumnType("text");

            // GET /api/transfers?accountId=... looks up both sides of a transfer.
            e.HasIndex(t => t.FromAccountId);
            e.HasIndex(t => t.ToAccountId);
        });

        modelBuilder.AddOutbox();
        modelBuilder.AddInbox();
    }
}
