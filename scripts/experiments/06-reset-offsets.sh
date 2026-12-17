#!/usr/bin/env bash
# PLAN 10.6: reset the consumer groups of AccountService (kafka-consumer-groups --reset-offsets) -> the messages are
# replayed, the inbox (processed_messages) + ledger unique index must stop any second effect: balances, ledger, inbox size unchanged.
#   phase 1: --to-datetime (only the batch created by this script is replayed)
#   phase 2: --to-earliest (the WHOLE history of the 3 topics is replayed; FULL=0 to skip).
#            Side effects: poison messages left on transfer.requested by 05a go to the DLQ again; any transfer that was never
#            processed (e.g. 05c if 05d was not run) would be processed now. Run it after the other experiments.
source "$(dirname "$0")/lib.sh"
ensure_infra
N=${N:-10}; AMT=10
GROUPS_TO_RESET=(account-service.transfer-requested account-service.account-credit-requested account-service.account-refund-requested)
TOPICS_OF=(transfer.requested account.credit-requested account.refund-requested)
snapshot() { echo "sum(balance)=$(sql_acc "select sum(balance) from accounts") ledger=$(sql_acc "select count(*) from ledger_entries") inbox=$(sql_acc "select count(*) from processed_messages") outbox=$(sql_acc "select count(*) from outbox_messages") completed=$(sql_tr "select count(*) from transfers where status='COMPLETED'") failed=$(sql_tr "select count(*) from transfers where status='FAILED'")"; }
total_lag() { local t=0 g; for g in "${GROUPS_TO_RESET[@]}"; do t=$((t + $(group_lag "$g"))); done; echo "$t"; }
wait_lag0() { local i; for ((i = 0; i < ${1:-120}; i++)); do [[ "$(total_lag)" == 0 ]] && return 0; sleep 1; done; return 1; }
reset_and_replay() { # mode-args...
  local desc=$1; shift
  stop_service account
  local before after dup0 dlq0
  before=$(snapshot); dlq0=$(topic_end_offset transfer.requested.dlq)
  log "snapshot before: $before"
  local i
  for i in 0 1 2; do
    groups_cli --reset-offsets --group "${GROUPS_TO_RESET[$i]}" --topic "${TOPICS_OF[$i]}" "$@" --execute | awk '$3 ~ /^[0-9]+$/ {print "  reset " $1, $2, "p"$3, "-> offset", $4}'
  done
  log "lag right after reset (= messages that will be replayed): $(total_lag)"
  : >"$LOG_DIR/account.log"
  start_account
  wait_lag0 180 && log "lag back to 0" || log "!! lag did not drain"
  sleep 3
  after=$(snapshot)
  log "snapshot after : $after"
  log "inbox skip lines in log: $(grep -cE 'Duplicate (TransferRequested|CreditRequested|RefundRequested)|already (processed|debited|credited|refunded)' "$LOG_DIR/account.log")"
  log "DLQ transfer.requested.dlq end offset: $dlq0 -> $(topic_end_offset transfer.requested.dlq)"
  assert_eq "$desc: balances/ledger/inbox/outbox/statuses unchanged" "$before" "$after"
}
start_transfer; start_account
S=$(create_account exp6-src 1000); D=$(create_account exp6-dst 0)
T0=$(docker exec tm-kafka date -u +%Y-%m-%dT%H:%M:%S.000); sleep 1
step "create $N transfers"
for _ in $(seq "$N"); do echo "$S $D $AMT"; done | batch_transfers 5 > "$RUN_DIR/exp6.ids"
wait_transfers_file "$RUN_DIR/exp6.ids" 60
wait_lag0 60
assert_eq "source balance" "$(money_add 1000 -$((N * AMT)))" "$(balance_of "$S")"
step "phase 1: reset --to-datetime $T0 (UTC)"
reset_and_replay "phase 1" --to-datetime "$T0"
assert_true "source invariant" check_invariant "$S" 1000
if [[ "${FULL:-1}" == 1 ]]; then
  step "phase 2: reset --to-earliest (full history)"
  reset_and_replay "phase 2" --to-earliest
  assert_true "source invariant" check_invariant "$S" 1000
fi
finish
