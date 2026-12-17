using Microsoft.EntityFrameworkCore;
using TransferMoney.Shared.Contracts;

namespace TransferMoney.Shared.Outbox;

/// <summary>
/// Transactional outbox: "publish" an event by inserting it into <c>outbox_messages</c> of the service's own
/// database, in the same transaction as the business change. Scoped (one per request / Kafka message).
/// </summary>
/// <remarks>
/// <para>Why: writing the business row to Postgres and the event to Kafka are two separate systems with no shared
/// transaction ("dual write"). Whatever order you do them in, a crash in between leaves them inconsistent.
/// With the outbox both writes go to the same database and commit or roll back together. Sending to Kafka
/// becomes a separate, retryable step done by <see cref="OutboxPublisher{TDbContext}"/>.</para>
/// <para><see cref="Add"/> only adds the row to the DbContext. It does <b>not</b> call SaveChanges: the caller's
/// <c>SaveChanges</c> + <c>Commit</c> writes it. After the commit the publisher is woken up
/// (<see cref="OutboxSignalInterceptor"/>), so the event usually leaves within milliseconds.</para>
/// </remarks>
public interface IOutbox
{
    /// <summary>Adds <paramref name="evt"/> to the outbox of the current DbContext.</summary>
    /// <param name="evt">The event. Topic from <see cref="EventTypes.TopicOf"/>, payload from <see cref="EventSerializer"/>.</param>
    /// <param name="key">Kafka message key (docs/PLAN.md section 4).</param>
    void Add(IntegrationEvent evt, string key);
}

/// <summary>Convenience overloads for <see cref="IOutbox"/>.</summary>
public static class OutboxExtensions
{
    /// <summary>Same as <see cref="IOutbox.Add"/> with a GUID key in "D" format (ADR 0001 section 3).</summary>
    public static void Add(this IOutbox outbox, IntegrationEvent evt, Guid key) => outbox.Add(evt, key.ToString("D"));
}

/// <summary><see cref="IOutbox"/> that adds rows to <typeparamref name="TDbContext"/> (the scoped context of the caller).</summary>
public sealed class EfOutbox<TDbContext>(TDbContext db) : IOutbox
    where TDbContext : DbContext
{
    public void Add(IntegrationEvent evt, string key)
    {
        ArgumentNullException.ThrowIfNull(evt);
        ArgumentException.ThrowIfNullOrEmpty(key);

        db.Set<OutboxMessage>().Add(new OutboxMessage
        {
            EventId = evt.EventId,
            Topic = EventTypes.TopicOf(evt),
            MessageKey = key,
            EventType = evt.EventType,
            // Serialized now, not at send time: the bytes (and so the eventId) never change between retries.
            Payload = EventSerializer.Serialize(evt),
            CreatedAt = DateTimeOffset.UtcNow,
        });
    }
}
