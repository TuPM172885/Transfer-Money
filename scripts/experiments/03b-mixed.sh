#!/usr/bin/env bash
# PLAN 10.3 variant B: debit and credit of the SAME account run on different topics/consumers, so they can run in parallel
# (A->B, B->A, C->A concurrently). With the conditional UPDATE (default) the balances must still be exact.
# Used by 03c-lost-update.sh too (it sets UNSAFE=1, which restarts AccountService with the read-modify-write flag).
source "$(dirname "$0")/lib.sh"
ensure_infra
N=${N:-30}; AMT=10
start_transfer
if [[ -n "${UNSAFE:-}" ]]; then
  start_account Experiments__UnsafeReadModifyWrite=true Experiments__UnsafeDelayMs=${UNSAFE_DELAY_MS:-20}
else
  start_account
fi
A=$(create_account exp3b-A 1000); B=$(create_account exp3b-B 1000); C=$(create_account exp3b-C 1000)
log "A=$A B=$B C=$C"
step "fire $N x (A->B) + $N x (B->A) + $N x (C->A) of $AMT, all at once"
{ for _ in $(seq "$N"); do echo "$A $B $AMT"; echo "$B $A $AMT"; echo "$C $A $AMT"; done; } | batch_transfers 30 > "$RUN_DIR/exp3b.ids"
wait_transfers_file "$RUN_DIR/exp3b.ids" 180
T=$((N * AMT))
log "expected: A=$(money_add 1000 $T) (1000 -$T +$T +$T), B=1000, C=$(money_add 1000 -$T)"
bad=0
for pair in "A:$A:$(money_add 1000 $T)" "B:$B:1000" "C:$C:$(money_add 1000 -$T)"; do
  IFS=: read -r name id exp <<<"$pair"
  log "account $name balance=$(balance_of "$id") expected=$exp"
  check_invariant "$id" 1000 || bad=$((bad + 1))
done
if [[ -n "${UNSAFE:-}" ]]; then
  # Variant C expects the BUG: at least one account whose balance disagrees with its ledger.
  assert_true "LOST UPDATE observed: $bad of 3 accounts have balance != initial + ledger" test "$bad" -ge 1
  log "sum of balances (should be 3000.00 if nothing was lost): $(sql_acc "select sum(balance) from accounts where id in ('$A','$B','$C')")"
else
  assert_eq "accounts violating balance = initial + ledger" 0 "$bad"
  assert_eq "A final balance" "$(money_add 1000 $T)" "$(balance_of "$A")"
  assert_eq "B final balance" 1000 "$(balance_of "$B")"
  assert_eq "C final balance" "$(money_add 1000 -$T)" "$(balance_of "$C")"
  assert_eq "money conserved (sum of A,B,C)" 3000 "$(sql_acc "select sum(balance) from accounts where id in ('$A','$B','$C')")"
fi
finish
