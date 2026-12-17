#!/usr/bin/env bash
# PLAN 10.5 (b): transient failure. Postgres goes down while AccountService handles the debit -> message goes to
# transfer.requested.retry; Postgres comes back -> the retry round succeeds, balance correct, debited once.
# To make the timing deterministic AccountService runs with Experiments__ConsumerDelayMs=3000 (handler sleeps 3 s, then
# touches the DB) and retry delays shortened to 2/4/6 s (default 5 s/30 s/2 min).
source "$(dirname "$0")/lib.sh"
ensure_infra
start_transfer "${SHORT_RETRY_ENV[@]}"; start_account Experiments__ConsumerDelayMs=3000 "${SHORT_RETRY_ENV[@]}"
S=$(create_account exp5b-src 500); D=$(create_account exp5b-dst 0)
RETRY=transfer.requested.retry
rbase=$(topic_end_offset $RETRY); log "$RETRY end offset before: $rbase"
trap 'docker start tm-postgres >/dev/null 2>&1; stop_all' EXIT
id=$(create_transfer "$S" "$D" 100); log "transfer $id accepted"
sleep 2   # event is published; handler is sleeping (3 s) before it touches the DB
step "docker stop tm-postgres"
docker stop tm-postgres >/dev/null; log "Postgres DOWN; waiting until the message is copied to $RETRY (3 in-place attempts: ~3x3 s + 1 s + 2 s backoff)"
wait_topic_grows $RETRY "$rbase" 60 && log "message reached $RETRY" || log "!! nothing on $RETRY yet"
step "docker start tm-postgres"
docker start tm-postgres >/dev/null; wait_pg; log "Postgres UP"
st=$(wait_transfer "$id" 90); log "transfer -> $st"
step "retry topic copies"
dump_topic $RETRY 0 "$rbase" 5 8000 | cut -c1-700
assert_true "message was copied to .retry" test "$(topic_end_offset $RETRY)" -gt "$rbase"
assert_eq "transfer status" COMPLETED "$st"
assert_eq "source balance (debited once)" 400 "$(balance_of "$S")"
assert_eq "dest balance" 100 "$(balance_of "$D")"
assert_eq "DEBIT rows" 1 "$(ledger_count "$S" DEBIT)"
assert_true "source invariant" check_invariant "$S" 500
finish
