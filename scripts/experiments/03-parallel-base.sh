#!/usr/bin/env bash
# PLAN 10.3 (base): 100 parallel transfers of 20 from ONE account holding 1000 -> exactly 50 succeed, balance 0, never negative, ledger = balance.
source "$(dirname "$0")/lib.sh"
ensure_infra
N=${N:-100}; AMT=20; INIT=1000
start_transfer ${TRANSFER_ENV_ONE:+"$TRANSFER_ENV_ONE"}
start_account
S=$(create_account exp3-src $INIT); D=$(create_account exp3-dst 0)
log "source=$S dest=$D"
before=$(topic_offsets transfer.requested)
step "fire $N transfers (concurrency 25)"
for _ in $(seq "$N"); do echo "$S $D $AMT"; done | batch_transfers 25 > "$RUN_DIR/exp3.ids"
wait_transfers_file "$RUN_DIR/exp3.ids" 180
after=$(topic_offsets transfer.requested)
log "transfer.requested end offsets before: $before"
log "transfer.requested end offsets after : $after   (per-partition delta: key = fromAccountId puts all $N in ONE partition; random key spreads them)"
OK=$((INIT / AMT))
assert_eq "COMPLETED" "$OK" "$(count_status "$RUN_DIR/exp3.ids" COMPLETED)"
assert_eq "FAILED (insufficient funds)" "$((N - OK))" "$(count_status "$RUN_DIR/exp3.ids" FAILED)"
assert_eq "source balance" 0 "$(balance_of "$S")"
assert_eq "dest balance" "$INIT" "$(balance_of "$D")"
assert_eq "negative balances" 0 "$(sql_acc "select count(*) from accounts where id in ('$S','$D') and balance<0")"
assert_true "source invariant" check_invariant "$S" $INIT
assert_true "dest invariant" check_invariant "$D" 0
log "failure reasons: $(sql_tr "select r || ' x' || c from (select coalesce(failure_reason,'-') r, count(*) c from transfers where from_account_id='$S' and status='FAILED' group by 1) t" | paste -sd' ')"
log "order check: of the 50 OLDEST transfers (created_at), how many succeeded: $(sql_tr "select count(*) from (select status from transfers where from_account_id='$S' order by created_at limit $OK) x where status='COMPLETED'") / $OK (parallel HTTP => creation order is not send order)"
finish
