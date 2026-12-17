#!/usr/bin/env bash
# PLAN 10.5 (c): permanent failure. Experiments__ThrowInDebitForAccountId=<source> makes the debit handler always throw ->
# 3 in-place attempts -> transfer.requested.retry rounds 1,2,3 (x-retry-count 1->2->3) -> transfer.requested.dlq.
# Meanwhile transfers of other accounts (same topic, possibly same partition) keep completing.
# Real timing (~2.5 min) with the ADR 0004 delays 5 s / 30 s / 2 min. SHORT=1 uses 2/4/6 s instead (05d does that).
# Leaves a state file for 05d-replay.sh.
source "$(dirname "$0")/lib.sh"
ensure_infra
RETRY_ENV=(); [[ -n "${SHORT:-}" ]] && RETRY_ENV=("${SHORT_RETRY_ENV[@]}")
start_transfer "${RETRY_ENV[@]}"
start_account "${RETRY_ENV[@]}"        # temporary instance only to create the account
S=$(create_account exp5c-poisoned-src 500); D=$(create_account exp5c-dst 0)
stop_service account
start_account Experiments__ThrowInDebitForAccountId="$S" "${RETRY_ENV[@]}"
RETRY=transfer.requested.retry; DLQ=transfer.requested.dlq
rbase=$(topic_end_offset $RETRY); dbase=$(topic_end_offset $DLQ)
log "retry end offset $rbase, dlq end offset $dbase"
t0=$(date +%s)
id=$(create_transfer "$S" "$D" 100); log "failing transfer $id (from $S)"
step "other accounts' transfers while the bad one is retrying"
ok=0
for i in 1 2 3 4 5 6; do
  a=$(create_account exp5c-other-$i 100); b=$(create_account exp5c-other-dst-$i 0)
  oid=$(create_transfer "$a" "$b" 10); [[ "$(wait_transfer "$oid" 20)" == COMPLETED ]] && ok=$((ok + 1))
done
log "$ok / 6 other transfers COMPLETED while $id is still $(transfer_status "$id") ($(( $(date +%s) - t0 )) s after the failing request)"
assert_eq "other transfers completed during retries" 6 "$ok"
step "wait for the DLQ message"
wait_topic_grows $DLQ "$dbase" 240 && log "reached DLQ $(( $(date +%s) - t0 )) s after the request" || log "!! not in DLQ in time"
step "retry topic copies (timestamp = when each copy was produced)"
dump_topic $RETRY 0 "$rbase" 10 6000 | sed -E 's/\{"eventId.*//' | cut -c1-520 | tee "$RUN_DIR/05c.retry"
step "DLQ copy"
dump_topic $DLQ 0 "$dbase" 1 6000 | sed -E 's/\{"eventId.*//' | cut -c1-700 | tee "$RUN_DIR/05c.dlq"
awk -F'\t' '{split($1,a,":"); print a[2]}' "$RUN_DIR/05c.retry" "$RUN_DIR/05c.dlq" | awk 'NR==1{p=$1; print "copy 1 at +0 ms (first copy)"} NR>1{printf "copy %d: +%d ms after previous copy\n", NR, $1-p; p=$1}'
assert_eq "retry copies" 3 "$(grep -c 'x-retry-count' "$RUN_DIR/05c.retry")"
assert_true "x-retry-count 1,2,3 in order" bash -c "[[ \$(grep -o 'x-retry-count:[0-9]' '$RUN_DIR/05c.retry' | paste -sd' ') == 'x-retry-count:1 x-retry-count:2 x-retry-count:3' ]]"
assert_true "DLQ copy has x-retry-count:3" grep -q 'x-retry-count:3' "$RUN_DIR/05c.dlq"
assert_eq "failing transfer status (stuck)" PENDING "$(transfer_status "$id")"
assert_eq "source balance untouched" 500 "$(balance_of "$S")"
printf 'S=%s\nD=%s\nID=%s\nDLQ_OFFSET=%s\n' "$S" "$D" "$id" "$dbase" >"$RUN_DIR/05c.state"
finish
