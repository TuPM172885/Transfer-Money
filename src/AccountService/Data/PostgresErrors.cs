using Microsoft.EntityFrameworkCore;
using Npgsql;

namespace TransferMoney.AccountService.Data;

public static class PostgresErrors
{
    /// <summary>SQLSTATE 23505 unique_violation.</summary>
    public const string UniqueViolation = "23505";

    /// <summary>Name of the unique index on ledger_entries (transfer_id, type), see the AccountService migrations.</summary>
    public const string LedgerTransferTypeIndex = "ix_ledger_entries_transfer_id_type";

    /// <summary>
    /// True only if SaveChanges failed on the ledger (transfer_id, type) unique index, i.e. this transfer step was
    /// already applied. Other unique violations (e.g. outbox event_id) are NOT swallowed: they propagate so the
    /// worker retries and the problem gets noticed.
    /// </summary>
    public static bool IsLedgerDuplicate(this DbUpdateException ex) =>
        ex.InnerException is PostgresException { SqlState: UniqueViolation, ConstraintName: LedgerTransferTypeIndex };

    /// <summary>Any unique violation (23505). Not used by the consumers; prefer <see cref="IsLedgerDuplicate"/>.</summary>
    public static bool IsUniqueViolation(this DbUpdateException ex) =>
        ex.InnerException is PostgresException { SqlState: UniqueViolation };
}
