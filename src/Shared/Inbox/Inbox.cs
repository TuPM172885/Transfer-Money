using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;

namespace TransferMoney.Shared.Inbox;

/// <summary>
/// Row of <c>processed_messages</c>: "consumer group X has handled event Y". PK (event_id, consumer_group).
/// Never cleaned up in the MVP.
/// </summary>
public sealed class ProcessedMessage
{
    public Guid EventId { get; set; }

    public required string ConsumerGroup { get; set; }

    public DateTimeOffset ProcessedAt { get; set; }
}

/// <summary>
/// Idempotent consumer ("inbox"): remembers which events a consumer group has already processed.
/// </summary>
/// <remarks>
/// Kafka delivers at-least-once: a message is read again after a crash before the offset commit, after a rebalance,
/// and the outbox publisher itself may send an event twice. The handler calls <see cref="TryMarkProcessedAsync"/>
/// first, inside the same DB transaction as its business change. Because the mark and the change commit or roll
/// back together, "marked" always means "fully applied" — a business-level exactly-once on top of at-least-once delivery.
/// </remarks>
public interface IInbox
{
    /// <summary>
    /// <c>INSERT INTO processed_messages ... ON CONFLICT DO NOTHING</c> in the <b>current</b> transaction.
    /// </summary>
    /// <returns>true if this is the first time; false if (eventId, consumerGroup) was already processed
    /// (the caller then rolls back, does nothing and lets the offset be committed).</returns>
    /// <exception cref="InvalidOperationException">No transaction is open on the DbContext.</exception>
    Task<bool> TryMarkProcessedAsync(Guid eventId, string consumerGroup, CancellationToken ct);
}

/// <summary><see cref="IInbox"/> on the caller's scoped <typeparamref name="TDbContext"/>.</summary>
public sealed class EfInbox<TDbContext>(TDbContext db) : IInbox
    where TDbContext : DbContext
{
    public async Task<bool> TryMarkProcessedAsync(Guid eventId, string consumerGroup, CancellationToken ct)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(consumerGroup);

        // Outside a transaction the mark would commit on its own, and a crash before the business change
        // would make the event look processed although nothing happened.
        if (db.Database.CurrentTransaction is null)
        {
            throw new InvalidOperationException("TryMarkProcessedAsync must run inside the handler's DB transaction.");
        }

        // ON CONFLICT DO NOTHING instead of "SELECT, then INSERT": atomic. If two instances handle the same
        // event at the same time (e.g. during a rebalance), the second INSERT waits for the first transaction;
        // when that commits, it does nothing and returns 0 rows -> duplicate.
        var rows = await db.Database.ExecuteSqlAsync($"""
            INSERT INTO processed_messages (event_id, consumer_group, processed_at)
            VALUES ({eventId}, {consumerGroup}, now())
            ON CONFLICT DO NOTHING
            """, ct);
        return rows == 1;
    }
}

public static class InboxExtensions
{
    public const string TableName = "processed_messages";

    /// <summary>Maps <see cref="ProcessedMessage"/> to <c>processed_messages</c>. Call from <c>OnModelCreating</c>.</summary>
    public static ModelBuilder AddInbox(this ModelBuilder modelBuilder)
    {
        modelBuilder.Entity<ProcessedMessage>(e =>
        {
            e.ToTable(TableName);
            // Per group, not just per event: two groups reading the same topic must each process it once.
            e.HasKey(m => new { m.EventId, m.ConsumerGroup });
            e.Property(m => m.EventId).HasColumnName("event_id");
            e.Property(m => m.ConsumerGroup).HasColumnName("consumer_group").HasColumnType("text");
            e.Property(m => m.ProcessedAt).HasColumnName("processed_at").HasDefaultValueSql("now()");
        });

        return modelBuilder;
    }

    /// <summary>Registers scoped <see cref="IInbox"/> for <typeparamref name="TDbContext"/>.</summary>
    public static IServiceCollection AddInbox<TDbContext>(this IServiceCollection services)
        where TDbContext : DbContext
    {
        services.TryAddScoped<IInbox, EfInbox<TDbContext>>();
        return services;
    }
}
