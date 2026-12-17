#!/usr/bin/env bash
# PLAN 10.5 (e): compensation. Transfer to the LOCKED account Dave: PENDING -> DEBITED -> REFUNDING -> FAILED,
# source balance back to the original, ledger has DEBIT + REFUND. ConsumerDelayMs=700 keeps each state visible long enough to poll.
source "$(dirname "$0")/lib.sh"
ensure_infra
start_transfer; start_account Experiments__ConsumerDelayMs=700
S=$(create_account exp5e-src 500)
dave_before=$(balance_of $DAVE)
id=$(create_transfer "$S" $DAVE 120); log "transfer $id: $S -> Dave (LOCKED), 120"
seen=""; last=""
for _ in $(seq 400); do
  s=$(transfer_status "$id"); [[ "$s" != "$last" ]] && { log "status: $s"; seen+="$s "; last=$s; }
  [[ "$s" == FAILED || "$s" == COMPLETED ]] && break; sleep 0.05
done
log "status sequence: $seen"
log "failureReason: $(transfer_json "$id" | jq -r .failureReason)"
log "ledger of the source:"; sql_acc "select type || ' ' || amount from ledger_entries where account_id='$S' order by created_at" | sed 's/^/  /'
assert_eq "final status" FAILED "$last"
assert_true "saw DEBITED and REFUNDING on the way" bash -c "[[ '$seen' == *DEBITED* && '$seen' == *REFUNDING* ]]"
assert_eq "source balance back to original" 500 "$(balance_of "$S")"
assert_eq "DEBIT rows" 1 "$(ledger_count "$S" DEBIT)"
assert_eq "REFUND rows" 1 "$(ledger_count "$S" REFUND)"
assert_eq "Dave untouched" "$dave_before" "$(balance_of $DAVE)"
assert_true "source invariant" check_invariant "$S" 500
finish
