namespace TransferMoney.Reliability.Tests;

/// <summary>All retry/DLQ test classes share one Kafka + Postgres + service stack (see <see cref="RetryDlqFixture"/>).</summary>
[CollectionDefinition(Name)]
public sealed class RetryDlqCollection : ICollectionFixture<RetryDlqFixture>
{
    public const string Name = "RetryDlq";
}
