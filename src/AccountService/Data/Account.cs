namespace TransferMoney.AccountService.Data;

/// <summary>Row of <c>accounts</c>. Balance changes never go through this entity: see <see cref="BalanceCommands"/>.</summary>
public sealed class Account
{
    public Guid Id { get; set; }

    public required string OwnerName { get; set; }

    /// <summary>numeric(18,2). A CHECK constraint keeps it &gt;= 0 (ADR 0002, layer 3).</summary>
    public decimal Balance { get; set; }

    public AccountStatus Status { get; set; } = AccountStatus.Active;

    /// <summary>Incremented by every balance change, to make the number of changes visible.</summary>
    public int Version { get; set; }

    public DateTimeOffset UpdatedAt { get; set; }
}

/// <summary>Stored as text: ACTIVE, LOCKED, CLOSED.</summary>
public enum AccountStatus
{
    Active,
    Locked,
    Closed,
}
