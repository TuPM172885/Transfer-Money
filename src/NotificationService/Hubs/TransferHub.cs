using Microsoft.AspNetCore.SignalR;

namespace TransferMoney.NotificationService.Hubs;

/// <summary>
/// SignalR hub at <c>/hubs/transfers</c>. Clients call <see cref="Subscribe"/> with an account id to get the
/// <c>TransferUpdated</c> pushes of every transfer from or to that account. Every connection is also put in the
/// <see cref="TransferGroups.All"/> group on connect, so a simple dashboard sees every transfer without subscribing.
/// </summary>
/// <remarks>
/// Groups live in memory of this one process (no Redis backplane): fine for a single NotificationService instance.
/// With several instances each would only know its own connections; that is what a SignalR backplane is for.
/// A connection's groups are dropped automatically when it disconnects; a reconnecting client must subscribe again.
/// </remarks>
public sealed class TransferHub : Hub<ITransferClient>
{
    public override async Task OnConnectedAsync()
    {
        await Groups.AddToGroupAsync(Context.ConnectionId, TransferGroups.All);
        await base.OnConnectedAsync();
    }

    /// <summary>Start receiving updates of transfers from or to <paramref name="accountId"/>.</summary>
    public Task Subscribe(Guid accountId) =>
        Groups.AddToGroupAsync(Context.ConnectionId, TransferGroups.ForAccount(accountId));

    /// <summary>Stop receiving updates of <paramref name="accountId"/>.</summary>
    public Task Unsubscribe(Guid accountId) =>
        Groups.RemoveFromGroupAsync(Context.ConnectionId, TransferGroups.ForAccount(accountId));
}

/// <summary>Methods the server calls on the client (strongly typed hub: no method-name strings in C#).</summary>
public interface ITransferClient
{
    /// <summary>Client method <c>TransferUpdated</c>.</summary>
    Task TransferUpdated(TransferUpdate update);
}

/// <summary>SignalR group names.</summary>
public static class TransferGroups
{
    /// <summary>Every connection (dashboard view).</summary>
    public const string All = "all";

    /// <summary><c>account:{accountId}</c>, e.g. <c>account:11111111-1111-1111-1111-111111111111</c>.</summary>
    public static string ForAccount(Guid accountId) => $"account:{accountId:D}";
}
