using Microsoft.EntityFrameworkCore;

namespace TransferMoney.Shared.Outbox;

/// <summary>
/// Row of <c>outbox_messages</c>: an event waiting to be (or already) published to Kafka.
/// Written by <see cref="IOutbox"/> in the same DB transaction as the business change, sent by
/// <see cref="OutboxPublisher{TDbContext}"/>.
/// </summary>
public sealed class OutboxMessage
{
    /// <summary>bigserial: <c>ORDER BY id</c> = insert order, not commit order (see ADR 0003 open issue 1).</summary>
    public long Id { get; set; }

    /// <summary>The event's <c>eventId</c> (unique). Same value on every resend, so consumers can drop duplicates.</summary>
    public Guid EventId { get; set; }

    public required string Topic { get; set; }

    public required string MessageKey { get; set; }

    public required string EventType { get; set; }

    /// <summary>The serialized event (UTF-8 JSON), sent byte-for-byte.</summary>
    public required byte[] Payload { get; set; }

    public DateTimeOffset CreatedAt { get; set; }

    /// <summary>null = not sent yet. Set once the broker acknowledged the message.</summary>
    public DateTimeOffset? SentAt { get; set; }

    /// <summary>Failed send attempts so far.</summary>
    public int Attempts { get; set; }

    public string? LastError { get; set; }
}

/// <summary>EF Core model configuration for the outbox table.</summary>
public static class OutboxModelBuilderExtensions
{
    public const string TableName = "outbox_messages";

    /// <summary>
    /// Maps <see cref="OutboxMessage"/> to <c>outbox_messages</c>. Call from <c>OnModelCreating</c> of every
    /// service DbContext that publishes events. Column names are written explicitly (snake_case) because the
    /// outbox publisher queries this table with raw SQL.
    /// </summary>
    public static ModelBuilder AddOutbox(this ModelBuilder modelBuilder)
    {
        modelBuilder.Entity<OutboxMessage>(e =>
        {
            e.ToTable(TableName);
            e.HasKey(m => m.Id);
            e.Property(m => m.Id).HasColumnName("id").UseSerialColumn();
            e.Property(m => m.EventId).HasColumnName("event_id");
            e.Property(m => m.Topic).HasColumnName("topic").HasColumnType("text");
            e.Property(m => m.MessageKey).HasColumnName("message_key").HasColumnType("text");
            e.Property(m => m.EventType).HasColumnName("event_type").HasColumnType("text");
            e.Property(m => m.Payload).HasColumnName("payload").HasColumnType("bytea");
            e.Property(m => m.CreatedAt).HasColumnName("created_at").HasDefaultValueSql("now()");
            e.Property(m => m.SentAt).HasColumnName("sent_at");
            e.Property(m => m.Attempts).HasColumnName("attempts").HasDefaultValue(0);
            e.Property(m => m.LastError).HasColumnName("last_error").HasColumnType("text");

            e.HasIndex(m => m.EventId).IsUnique().HasDatabaseName("ix_outbox_messages_event_id");

            // Partial index: only unsent rows are in it, so the publisher's
            // "WHERE sent_at IS NULL ORDER BY id" stays fast even with millions of sent rows in the table.
            e.HasIndex(m => m.Id).HasFilter("sent_at IS NULL").HasDatabaseName("ix_outbox_messages_unsent");
        });

        return modelBuilder;
    }
}
