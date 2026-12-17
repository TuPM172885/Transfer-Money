#!/usr/bin/env bash
# PLAN 10.5 (d): replay. Turn the failure flag off, replay the DLQ message with tools/DlqReplay -> the transfer completes;
# replaying the same message again is skipped by the inbox (no second debit).
# Uses the state of 05c (or runs 05c with SHORT=1 first when there is none).
source "$(dirname "$0")/lib.sh"
[[ -f "$RUN_DIR/05c.state" ]] || { log "no 05c state; running 05c with short retry delays first"; SHORT=1 "$EXP_DIR/05c-permanent-failure.sh" >"$LOG_DIR/05c-prelude.log" 2>&1 || log "(05c prelude reported failures, see $LOG_DIR/05c-prelude.log)"; }
source "$RUN_DIR/05c.state"
ensure_infra
build_once
start_transfer; start_account     # WITHOUT the flag
log "DLQ before replay:"; dlq_tool list transfer.requested | tail -5
step "replay offset $DLQ_OFFSET"
dlq_tool replay transfer.requested --offset "$DLQ_OFFSET" | tail -3
st=$(wait_transfer "$ID" 60); log "transfer $ID -> $st"
assert_eq "transfer status after replay" COMPLETED "$st"
assert_eq "source balance" 400 "$(balance_of "$S")"
assert_eq "dest balance" 100 "$(balance_of "$D")"
step "replay the same message AGAIN"
before=$(ledger_count "$S")
dlq_tool replay transfer.requested --offset "$DLQ_OFFSET" | tail -3
sleep 8
assert_eq "ledger rows for source (no second debit)" "$before" "$(ledger_count "$S")"
assert_eq "source balance still" 400 "$(balance_of "$S")"
log "inbox lines in account.log: $(grep -cE 'Duplicate TransferRequested|already (processed|debited)' "$LOG_DIR/account.log")"
assert_true "inbox skipped the second replay" test "$(grep -cE 'Duplicate TransferRequested|already (processed|debited)' "$LOG_DIR/account.log")" -ge 1
assert_true "source invariant" check_invariant "$S" 500
rm -f "$RUN_DIR/05c.state"
finish
