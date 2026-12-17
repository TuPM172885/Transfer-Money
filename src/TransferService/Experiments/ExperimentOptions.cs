namespace TransferMoney.TransferService.Experiments;

/// <summary>
/// EXPERIMENT-ONLY switches (section <c>Experiments</c>) for docs/PLAN.md section 10. All off by default; never set them
/// outside a local experiment. Every flag that is on is logged as a Warning ("EXPERIMENT FLAG ON: ...") at startup.
/// </summary>
public sealed class ExperimentOptions
{
    public const string SectionName = "Experiments";

    /// <summary>
    /// EXPERIMENT ONLY (PLAN 10.3 variant A). When true, the Kafka key of <c>transfer.requested</c> is a random Guid
    /// instead of fromAccountId, so the debits of one account spread over all partitions and lose their order (which
    /// requests get rejected for insufficient funds changes), while the balance stays correct thanks to the
    /// conditional UPDATE in Account Service. Example: <c>Experiments__RandomTransferRequestedKey=true</c>.
    /// </summary>
    public bool RandomTransferRequestedKey { get; set; }

    /// <summary>Human-readable list of the flags that are on, logged as Warnings at startup.</summary>
    public IEnumerable<string> DescribeActiveFlags()
    {
        if (RandomTransferRequestedKey)
        {
            yield return "RandomTransferRequestedKey=true (transfer.requested key is a random Guid, not fromAccountId: no per-account order)";
        }
    }
}
