using Microsoft.AspNetCore.SignalR;
using TransferMoney.NotificationService.Hubs;

namespace TransferMoney.NotificationService.Consumers;

/// <summary>Pushes a <see cref="TransferUpdate"/> to the groups of both accounts and to <see cref="TransferGroups.All"/>.</summary>
public sealed class TransferNotifier(IHubContext<TransferHub, ITransferClient> hub, ILogger<TransferNotifier> logger)
{
    public async Task PushAsync(TransferUpdate update, CancellationToken ct)
    {
        List<string> groups = [TransferGroups.All];
        if (update.FromAccountId is { } from)
        {
            groups.Add(TransferGroups.ForAccount(from));
        }

        if (update.ToAccountId is { } to)
        {
            groups.Add(TransferGroups.ForAccount(to));
        }

        // Careful: SignalR does NOT de-duplicate across groups. Clients.Groups(a, b) sends to every member of a, then
        // to every member of b, so a connection in "all" that also subscribed to Alice gets this update twice (three
        // times for a transfer between two accounts it subscribed to). Accepted, like a Kafka redelivery: the UI
        // merges updates by transferId. Because every connection is in "all", a client that wants each push exactly
        // once can simply not call Subscribe.
        ct.ThrowIfCancellationRequested();
        await hub.Clients.Groups(groups).TransferUpdated(update);

        logger.LogInformation("Pushed {Status} for transfer {TransferId} to {Groups}",
            update.Status, update.TransferId, string.Join(", ", groups));
    }
}
