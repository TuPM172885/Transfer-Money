using Microsoft.EntityFrameworkCore;
using Testcontainers.PostgreSql;
using TransferMoney.AccountService.Data;

namespace TransferMoney.AccountService.Tests;

/// <summary>One Postgres container for the whole collection; every test gets its own fresh database (real migrations).</summary>
public sealed class PostgresFixture : IAsyncLifetime
{
    private readonly PostgreSqlContainer _container = new PostgreSqlBuilder("postgres:17").WithCommand("-c", "max_connections=1000").Build();

    public Task InitializeAsync() => _container.StartAsync();

    public Task DisposeAsync() => _container.DisposeAsync().AsTask();

    /// <summary>Creates a new database, applies the production migrations and returns a context factory for it.</summary>
    public async Task<TestDb> CreateDatabaseAsync()
    {
        var name = "account_" + Guid.NewGuid().ToString("N")[..12];
        var cs = new Npgsql.NpgsqlConnectionStringBuilder(_container.GetConnectionString()) { Database = name, Pooling = true, MaxPoolSize = 60 }.ConnectionString;
        var db = new TestDb(cs);
        await using var ctx = db.NewContext();
        await ctx.Database.MigrateAsync();
        return db;
    }
}

public sealed class TestDb(string connectionString)
{
    public string ConnectionString { get; } = connectionString;

    public AccountDbContext NewContext() => new(new DbContextOptionsBuilder<AccountDbContext>()
        .UseNpgsql(ConnectionString)
        .UseSnakeCaseNamingConvention()
        .Options);

    public async Task<Guid> AddAccountAsync(decimal balance, AccountStatus status = AccountStatus.Active)
    {
        await using var db = NewContext();
        var id = Guid.NewGuid();
        db.Accounts.Add(new Account { Id = id, OwnerName = "t", Balance = balance, Status = status, UpdatedAt = DateTimeOffset.UtcNow });
        await db.SaveChangesAsync();
        return id;
    }

    public async Task<Account> GetAsync(Guid id)
    {
        await using var db = NewContext();
        return await db.Accounts.AsNoTracking().SingleAsync(a => a.Id == id);
    }
}

[CollectionDefinition(Name)]
public sealed class PostgresCollection : ICollectionFixture<PostgresFixture>
{
    public const string Name = "postgres";
}
