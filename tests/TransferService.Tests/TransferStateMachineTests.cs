using TransferMoney.Shared.Contracts;
using TransferMoney.TransferService.Domain;
using TransferMoney.TransferService.Saga;
using static TransferMoney.TransferService.Domain.TransferStatus;

namespace TransferMoney.TransferService.Tests;

/// <summary>Every cell of the table in docs/adr/0001-event-contracts.md section 6: 5 states x 5 events.</summary>
public class TransferStateMachineTests
{
    private const string Reason = "SOME_REASON";
    private static readonly Guid Id = Guid.NewGuid();
    private static readonly Guid A = Guid.NewGuid();
    private static readonly Guid B = Guid.NewGuid();

    public static readonly string[] EventNames = ["Debited", "DebitFailed", "Credited", "CreditFailed", "Refunded"];

    private static IntegrationEvent Make(string name) => name switch
    {
        "Debited" => new AccountDebited { CorrelationId = Id, AccountId = A, Amount = 10m },
        "DebitFailed" => new AccountDebitFailed { CorrelationId = Id, AccountId = A, Amount = 10m, Reason = Reason },
        "Credited" => new AccountCredited { CorrelationId = Id, AccountId = B, Amount = 10m },
        "CreditFailed" => new AccountCreditFailed { CorrelationId = Id, AccountId = B, FromAccountId = A, Amount = 10m, Reason = Reason },
        "Refunded" => new AccountRefunded { CorrelationId = Id, AccountId = A, Amount = 10m, Reason = Reason },
        _ => throw new ArgumentException(name),
    };

    // (current status, event, expected kind, expected new status, expects reason, expected outgoing)
    public static TheoryData<TransferStatus, string, TransitionKind, TransferStatus?, bool, OutgoingEvent> Table()
    {
        const TransitionKind T = TransitionKind.Transition, D = TransitionKind.Duplicate, L = TransitionKind.Late, I = TransitionKind.Impossible;
        const OutgoingEvent None = OutgoingEvent.None, Done = OutgoingEvent.TransferCompleted, Fail = OutgoingEvent.TransferFailed;
        return new()
        {
            // PENDING
            { Pending, "Debited", T, Debited, false, None },
            { Pending, "DebitFailed", T, Failed, true, Fail },
            { Pending, "Credited", T, Completed, false, Done },
            { Pending, "CreditFailed", T, Refunding, true, None },
            { Pending, "Refunded", T, Failed, true, Fail },
            // DEBITED
            { Debited, "Debited", D, null, false, None },
            { Debited, "DebitFailed", I, null, false, None },
            { Debited, "Credited", T, Completed, false, Done },
            { Debited, "CreditFailed", T, Refunding, true, None },
            { Debited, "Refunded", T, Failed, true, Fail },
            // REFUNDING
            { Refunding, "Debited", L, null, false, None },
            { Refunding, "DebitFailed", I, null, false, None },
            { Refunding, "Credited", I, null, false, None },
            { Refunding, "CreditFailed", D, null, false, None },
            { Refunding, "Refunded", T, Failed, true, Fail },
            // COMPLETED (absorbing)
            { Completed, "Debited", L, null, false, None },
            { Completed, "DebitFailed", I, null, false, None },
            { Completed, "Credited", D, null, false, None },
            { Completed, "CreditFailed", I, null, false, None },
            { Completed, "Refunded", I, null, false, None },
            // FAILED (absorbing)
            { Failed, "Debited", L, null, false, None },
            { Failed, "DebitFailed", D, null, false, None },
            { Failed, "Credited", I, null, false, None },
            { Failed, "CreditFailed", L, null, false, None },
            { Failed, "Refunded", D, null, false, None },
        };
    }

    [Theory]
    [MemberData(nameof(Table))]
    public void Evaluate_matches_adr_table(TransferStatus current, string eventName, TransitionKind kind,
        TransferStatus? newStatus, bool hasReason, OutgoingEvent outgoing)
    {
        var decision = TransferStateMachine.Evaluate(current, Make(eventName));

        Assert.Equal(kind, decision.Kind);
        Assert.Equal(newStatus, decision.NewStatus);
        Assert.Equal(outgoing, decision.Outgoing);
        Assert.Equal(kind != TransitionKind.Transition, decision.IsNoOp);
        if (hasReason)
        {
            Assert.Equal(Reason, decision.FailureReason);
        }
        else
        {
            Assert.Null(decision.FailureReason);
        }
    }

    [Fact]
    public void Table_covers_every_cell()
    {
        var cells = Table().Select(r => ((TransferStatus)r[0], (string)r[1])).ToHashSet();
        Assert.Equal(Enum.GetValues<TransferStatus>().Length * EventNames.Length, cells.Count);
    }

    [Theory]
    [InlineData(Completed)]
    [InlineData(Failed)]
    public void Terminal_states_are_absorbing(TransferStatus terminal)
    {
        Assert.True(terminal.IsTerminal());
        foreach (var name in EventNames)
        {
            Assert.NotEqual(TransitionKind.Transition, TransferStateMachine.Evaluate(terminal, Make(name)).Kind);
        }
    }

    [Fact]
    public void Only_transitions_carry_a_new_status_and_outgoing_event()
    {
        foreach (var s in Enum.GetValues<TransferStatus>())
        foreach (var name in EventNames)
        {
            var d = TransferStateMachine.Evaluate(s, Make(name));
            if (d.IsNoOp)
            {
                Assert.Null(d.NewStatus);
                Assert.Equal(OutgoingEvent.None, d.Outgoing);
            }
            else
            {
                Assert.NotNull(d.NewStatus);
                Assert.NotEqual(s, d.NewStatus);
            }
        }
    }

    [Fact]
    public void Evaluate_rejects_events_transfer_service_does_not_handle()
    {
        var evt = new TransferRequested { CorrelationId = Id, FromAccountId = A, ToAccountId = B, Amount = 1m };
        Assert.Throws<ArgumentException>(() => TransferStateMachine.Evaluate(Pending, evt));
    }

    // ---- Out-of-order delivery (five topics, no global order) ----

    private static TransferStatus Run(TransferStatus start, params string[] events)
    {
        var s = start;
        foreach (var e in events)
        {
            var d = TransferStateMachine.Evaluate(s, Make(e));
            if (!d.IsNoOp) s = d.NewStatus!.Value;
        }
        return s;
    }

    [Fact]
    public void Happy_path_in_order() => Assert.Equal(Completed, Run(Pending, "Debited", "Credited"));

    [Fact]
    public void Credited_before_debited_still_completes_and_late_debited_is_ignored() =>
        Assert.Equal(Completed, Run(Pending, "Credited", "Debited"));

    [Fact]
    public void Compensation_in_order() => Assert.Equal(Failed, Run(Pending, "Debited", "CreditFailed", "Refunded"));

    [Fact]
    public void Refunded_overtakes_credit_failed() => Assert.Equal(Failed, Run(Pending, "Debited", "Refunded", "CreditFailed"));

    [Fact]
    public void Refunded_overtakes_everything() => Assert.Equal(Failed, Run(Pending, "Refunded", "CreditFailed", "Debited"));

    [Fact]
    public void Credit_failed_before_debited_then_refunded() => Assert.Equal(Failed, Run(Pending, "CreditFailed", "Debited", "Refunded"));

    [Fact]
    public void Duplicates_do_not_change_state()
    {
        Assert.Equal(Debited, Run(Pending, "Debited", "Debited", "Debited"));
        Assert.Equal(Completed, Run(Pending, "Debited", "Credited", "Credited"));
        Assert.Equal(Failed, Run(Pending, "DebitFailed", "DebitFailed"));
    }

    // ---- AllowedFrom (WHERE status IN (...) of the conditional UPDATE) ----

    [Fact]
    public void AllowedFrom_for_debited_from_pending_is_only_pending()
    {
        var evt = Make("Debited");
        var decision = TransferStateMachine.Evaluate(Pending, evt);
        Assert.Equal([Pending], TransferStateMachine.AllowedFrom(evt, decision));
    }

    [Fact]
    public void AllowedFrom_for_completed_via_credited_is_pending_and_debited()
    {
        var evt = Make("Credited");
        var decision = TransferStateMachine.Evaluate(Debited, evt);
        Assert.Equal([Pending, Debited], TransferStateMachine.AllowedFrom(evt, decision));
    }

    [Fact]
    public void AllowedFrom_for_failed_via_refunded_is_pending_debited_refunding()
    {
        var evt = Make("Refunded");
        var decision = TransferStateMachine.Evaluate(Refunding, evt);
        Assert.Equal([Pending, Debited, Refunding], TransferStateMachine.AllowedFrom(evt, decision));
    }

    [Fact]
    public void AllowedFrom_for_refunding_via_credit_failed_is_pending_and_debited()
    {
        var evt = Make("CreditFailed");
        var decision = TransferStateMachine.Evaluate(Pending, evt);
        Assert.Equal([Pending, Debited], TransferStateMachine.AllowedFrom(evt, decision));
    }

    [Fact]
    public void AllowedFrom_for_debit_failed_from_pending_is_only_pending()
    {
        var evt = Make("DebitFailed");
        var decision = TransferStateMachine.Evaluate(Pending, evt);
        Assert.Equal([Pending], TransferStateMachine.AllowedFrom(evt, decision));
    }

    [Fact]
    public void AllowedFrom_never_contains_terminal_states_for_a_transition()
    {
        foreach (var s in Enum.GetValues<TransferStatus>())
        foreach (var name in EventNames)
        {
            var evt = Make(name);
            var d = TransferStateMachine.Evaluate(s, evt);
            if (d.IsNoOp) continue;
            var allowed = TransferStateMachine.AllowedFrom(evt, d);
            Assert.Contains(s, allowed);
            Assert.DoesNotContain(Completed, allowed);
            Assert.DoesNotContain(Failed, allowed);
        }
    }

    [Fact]
    public void TransferStatusNames_round_trip()
    {
        foreach (var s in Enum.GetValues<TransferStatus>())
        {
            Assert.Equal(s, TransferStatusNames.Parse(s.ToName()));
        }
        Assert.Equal("PENDING", Pending.ToName());
        Assert.Throws<ArgumentOutOfRangeException>(() => TransferStatusNames.Parse("NOPE"));
    }
}
