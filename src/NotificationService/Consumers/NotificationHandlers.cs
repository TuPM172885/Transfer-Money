using TransferMoney.NotificationService.Hubs;
using TransferMoney.Shared.Contracts;
using TransferMoney.Shared.Kafka;

namespace TransferMoney.NotificationService.Consumers;

// Kafka handlers: turn a saga event into a SignalR push.
//
// No database, so no inbox (processed_messages) and no outbox: ADR 0003 open issue 8. Delivery is at-least-once, so
// after a crash/rebalance an event can be handled twice and the browser gets the same push twice. That is accepted:
// the UI keys transfers by transferId and just shows the latest status, which is naturally idempotent.
//
// Order: the four topics are consumed by four independent consumers, so a client may see COMPLETED before DEBITED
// (e.g. one consumer lags). The UI should not let an intermediate status overwrite a final one.

/// <summary>account.debited → DEBITED (money left the source account; the credit is still pending).</summary>
public sealed class AccountDebitedNotificationHandler(TransferNotifier notifier) : IKafkaHandler<AccountDebited>
{
    public Task HandleAsync(AccountDebited evt, KafkaMessageContext context, CancellationToken ct) =>
        // The event has only the debited account: toAccountId is unknown here.
        notifier.PushAsync(new TransferUpdate(
            evt.CorrelationId, TransferStatuses.Debited, Reason: null,
            FromAccountId: evt.AccountId, ToAccountId: null, evt.Amount, evt.OccurredAt), ct);
}

/// <summary>account.credit-failed → REFUNDING (credit rejected, the debit is being compensated).</summary>
public sealed class AccountCreditFailedNotificationHandler(TransferNotifier notifier) : IKafkaHandler<AccountCreditFailed>
{
    public Task HandleAsync(AccountCreditFailed evt, KafkaMessageContext context, CancellationToken ct) =>
        // AccountId is the account that could not be credited, i.e. the destination.
        notifier.PushAsync(new TransferUpdate(
            evt.CorrelationId, TransferStatuses.Refunding, evt.Reason,
            evt.FromAccountId, evt.AccountId, evt.Amount, evt.OccurredAt), ct);
}

/// <summary>transfer.completed → COMPLETED.</summary>
public sealed class TransferCompletedNotificationHandler(TransferNotifier notifier) : IKafkaHandler<TransferCompleted>
{
    public Task HandleAsync(TransferCompleted evt, KafkaMessageContext context, CancellationToken ct) =>
        notifier.PushAsync(new TransferUpdate(
            evt.CorrelationId, TransferStatuses.Completed, Reason: null,
            evt.FromAccountId, evt.ToAccountId, evt.Amount, evt.OccurredAt), ct);
}

/// <summary>transfer.failed → FAILED.</summary>
public sealed class TransferFailedNotificationHandler(TransferNotifier notifier) : IKafkaHandler<TransferFailed>
{
    public Task HandleAsync(TransferFailed evt, KafkaMessageContext context, CancellationToken ct) =>
        notifier.PushAsync(new TransferUpdate(
            evt.CorrelationId, TransferStatuses.Failed, evt.Reason,
            evt.FromAccountId, evt.ToAccountId, evt.Amount, evt.OccurredAt), ct);
}
