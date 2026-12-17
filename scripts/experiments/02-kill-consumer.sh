#!/usr/bin/env bash
# PLAN 10.2: kill -9 the AccountService while it is processing (offset not yet committed) -> debit must happen exactly once.
# ConsumerDelayMs=1500 makes every handler sleep first, so the kill lands while messages are consumed but NOT committed.
source "$(dirname "$0")/lib.sh"
ensure_infra
N=${N:-20}; AMT=10
start_transfer
start_account Experiments__ConsumerDelayMs=1500
S=$(create_account exp2-src 1000); D=$(create_account exp2-dst 0)
log "source=$S dest=$D"
step "send $N transfers of $AMT"
for _ in $(seq "$N"); do echo "$S $D $AMT"; done | batch_transfers 10 > "$RUN_DIR/exp2.ids"
log "accepted: $(wc -l < "$RUN_DIR/exp2.ids")"
until [[ "$(ledger_count "$S" DEBIT)" -ge 3 ]]; do sleep 0.3; done
G=account-service.transfer-requested
log "group state just before the kill:"; group_describe "$G" | awk '$2=="transfer.requested" {printf "  p%s committed=%s end=%s lag=%s\n",$3,$4,$5,$6}'
log "debits written before kill: $(ledger_count "$S" DEBIT) / $N"
step "kill -9 AccountService"
stop_service account KILL
log "debits after kill: $(ledger_count "$S" DEBIT); committed offsets (messages in flight are NOT committed):"
group_describe "$G" | awk '$2=="transfer.requested" {printf "  p%s committed=%s end=%s lag=%s\n",$3,$4,$5,$6}'
step "restart AccountService (no delay)"
start_account
wait_transfers_file "$RUN_DIR/exp2.ids" 120
step "verify"
assert_eq "COMPLETED transfers" "$N" "$(count_status "$RUN_DIR/exp2.ids" COMPLETED)"
assert_eq "DEBIT ledger rows for source (exactly one per transfer)" "$N" "$(ledger_count "$S" DEBIT)"
assert_eq "source balance" "$(money_add 1000 -$((N * AMT)))" "$(balance_of "$S")"
assert_eq "dest balance" "$((N * AMT))" "$(balance_of "$D")"
assert_true "source: balance = initial + ledger" check_invariant "$S" 1000
assert_true "dest:   balance = initial + ledger" check_invariant "$D" 0
log "redelivered messages skipped by the inbox after restart (log lines):"
grep -ciE "Duplicate TransferRequested|already (processed|debited)" "$LOG_DIR/account.log" || true

step "part 2: the nasty window = DB committed, offset NOT committed (simulated by rewinding the committed offset by 3)"
stop_service account
P=$(group_describe "$G" | awk '$2=="transfer.requested" && $5+0>m {m=$5; p=$3} END{print p}')
log "rewinding partition $P of $G by 3 (the 3 last messages will be redelivered)"
groups_cli --reset-offsets --group "$G" --topic "transfer.requested:$P" --shift-by -3 --execute | tail -3
start_account
sleep 15
dups=$(grep -cE "Duplicate TransferRequested|already (processed|debited)" "$LOG_DIR/account.log" || true)
log "log lines 'duplicate/already processed' after redelivery: $dups"
assert_true "inbox skipped the redelivered messages" test "$dups" -ge 3
assert_eq "DEBIT ledger rows still" "$N" "$(ledger_count "$S" DEBIT)"
assert_eq "source balance unchanged" "$(money_add 1000 -$((N * AMT)))" "$(balance_of "$S")"
assert_true "source invariant after redelivery" check_invariant "$S" 1000
finish
