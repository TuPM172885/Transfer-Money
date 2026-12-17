namespace TransferMoney.AccountService.Data;

/// <summary>
/// Row of <c>ledger_entries</c>: append-only history of balance changes.
/// Unique (transfer_id, type): one DEBIT, one CREDIT and one REFUND per transfer at most (ADR 0002, layer 2).
/// </summary>
public sealed class LedgerEntry
{
    public Guid Id { get; set; } = Guid.NewGuid();

    public Guid AccountId { get; set; }

    /// <summary>The transfer (= the event's correlationId) that caused this change.</summary>
    public Guid TransferId { get; set; }

    /// <summary>Always positive; <see cref="Type"/> says in which direction the money moved.</summary>
    public decimal Amount { get; set; }

    public LedgerEntryType Type { get; set; }

    public DateTimeOffset CreatedAt { get; set; } = DateTimeOffset.UtcNow;
}

/// <summary>Stored as text: DEBIT, CREDIT, REFUND.</summary>
public enum LedgerEntryType
{
    Debit,
    Credit,
    Refund,
}
