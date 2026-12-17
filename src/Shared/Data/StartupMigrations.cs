using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Storage;
using Npgsql;

namespace TransferMoney.Shared.Data;

/// <summary>
/// Applies EF Core migrations at startup so that several instances of one service can start at the same time
/// against the same database (local dev convenience; in production migrations are a separate deployment step).
/// </summary>
/// <remarks>
/// <para><b>Why a lock of our own:</b> EF Core's built-in migration lock is not enough on a brand-new database.
/// Npgsql first runs <c>CREATE TABLE IF NOT EXISTS "__EFMigrationsHistory"</c> and only then
/// <c>LOCK TABLE</c>s it, so two instances can both see "nothing applied yet" and both run the first migration;
/// the slower one crashes with 42P07 "relation ... already exists".</para>
/// <para><b>How:</b> a Postgres <i>session advisory lock</i> (<c>pg_advisory_lock(key)</c>) taken on one open
/// connection. The first instance gets it and migrates (and seeds); the others block on the same call, then find
/// nothing pending. The lock belongs to the connection, so it is also released if the process dies.
/// Use a distinct key per database, see the constants in each service's <c>Program.cs</c>.</para>
/// </remarks>
public static class StartupMigrations
{
    /// <summary>SQLSTATE 42P04 duplicate_database.</summary>
    private const string DuplicateDatabase = "42P04";

    /// <summary>
    /// Creates the database if it is missing, then runs <c>MigrateAsync</c> followed by <paramref name="afterMigrate"/>
    /// (e.g. seeding) while holding the advisory lock <paramref name="lockKey"/>.
    /// </summary>
    public static async Task MigrateExclusiveAsync(
        this DbContext db, long lockKey, Func<CancellationToken, Task>? afterMigrate = null, CancellationToken ct = default)
    {
        // The advisory lock needs a connection to the database itself, so it must exist first. Normally the
        // Postgres init script created it; if not, create it here and tolerate a parallel instance doing the same.
        await EnsureDatabaseExistsAsync(db, ct);

        // Keep ONE connection open for the whole block: the lock is held by this session, and EF uses the
        // already-open connection for the migrations instead of opening (and closing) its own.
        await db.Database.OpenConnectionAsync(ct);
        try
        {
            await db.Database.ExecuteSqlAsync($"SELECT pg_advisory_lock({lockKey})", ct);
            try
            {
                await db.Database.MigrateAsync(ct);
                if (afterMigrate is not null)
                {
                    await afterMigrate(ct);
                }
            }
            finally
            {
                // CancellationToken.None: release even if startup is being cancelled.
                await db.Database.ExecuteSqlAsync($"SELECT pg_advisory_unlock({lockKey})", CancellationToken.None);
            }
        }
        finally
        {
            await db.Database.CloseConnectionAsync();
        }
    }

    private static async Task EnsureDatabaseExistsAsync(DbContext db, CancellationToken ct)
    {
        var creator = db.GetService<IRelationalDatabaseCreator>();
        if (await creator.ExistsAsync(ct))
        {
            return;
        }

        try
        {
            await creator.CreateAsync(ct);
        }
        catch (PostgresException ex) when (ex.SqlState == DuplicateDatabase)
        {
            // Another instance created it between our check and our CREATE DATABASE: fine.
        }
    }
}
