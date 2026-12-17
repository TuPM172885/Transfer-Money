namespace TransferMoney.TransferService.Domain;

/// <summary>
/// Saga state of a transfer (docs/adr/0001-event-contracts.md section 6).
/// Stored as text: PENDING, DEBITED, REFUNDING, COMPLETED, FAILED (see <see cref="TransferStatusNames"/>).
/// </summary>
public enum TransferStatus
{
    /// <summary>Accepted by the API, TransferRequested in the outbox, waiting for Account Service.</summary>
    Pending,

    /// <summary>Source account debited, waiting for the credit of the destination.</summary>
    Debited,

    /// <summary>Credit failed, waiting for the refund of the source account.</summary>
    Refunding,

    /// <summary>Terminal (absorbing): money moved.</summary>
    Completed,

    /// <summary>Terminal (absorbing): nothing moved, or the debit was refunded.</summary>
    Failed,
}

/// <summary>The wire/database spelling of <see cref="TransferStatus"/>, shared by EF Core and the API.</summary>
public static class TransferStatusNames
{
    public const string Pending = "PENDING";
    public const string Debited = "DEBITED";
    public const string Refunding = "REFUNDING";
    public const string Completed = "COMPLETED";
    public const string Failed = "FAILED";

    public static string ToName(this TransferStatus status) => status switch
    {
        TransferStatus.Pending => Pending,
        TransferStatus.Debited => Debited,
        TransferStatus.Refunding => Refunding,
        TransferStatus.Completed => Completed,
        TransferStatus.Failed => Failed,
        _ => throw new ArgumentOutOfRangeException(nameof(status), status, null),
    };

    public static TransferStatus Parse(string name) => name switch
    {
        Pending => TransferStatus.Pending,
        Debited => TransferStatus.Debited,
        Refunding => TransferStatus.Refunding,
        Completed => TransferStatus.Completed,
        Failed => TransferStatus.Failed,
        _ => throw new ArgumentOutOfRangeException(nameof(name), name, "Unknown transfer status."),
    };

    public static bool IsTerminal(this TransferStatus status) =>
        status is TransferStatus.Completed or TransferStatus.Failed;
}

/// <summary>One row of <c>transfers</c> in transfer_db.</summary>
public sealed class Transfer
{
    public Guid Id { get; set; }

    public Guid FromAccountId { get; set; }

    public Guid ToAccountId { get; set; }

    /// <summary>numeric(18,2). Money is always decimal, never double.</summary>
    public decimal Amount { get; set; }

    public TransferStatus Status { get; set; }

    /// <summary>Set when the transfer moves to FAILED (or already at REFUNDING).</summary>
    public string? FailureReason { get; set; }

    public DateTimeOffset CreatedAt { get; set; }

    public DateTimeOffset UpdatedAt { get; set; }
}
