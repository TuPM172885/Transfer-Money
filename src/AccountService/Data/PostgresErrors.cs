using Microsoft.EntityFrameworkCore;
using Npgsql;

namespace TransferMoney.AccountService.Data;

public static class PostgresErrors
{
    /// <summary>SQLSTATE 23505 unique_violation.</summary>
    public const string UniqueViolation = "23505";

    /// <summary>True if SaveChanges failed because of a unique index (e.g. ledger (transfer_id, type)).</summary>
    public static bool IsUniqueViolation(this DbUpdateException ex) =>
        ex.InnerException is PostgresException { SqlState: UniqueViolation };
}
