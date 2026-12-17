#!/usr/bin/env bash
# PLAN 10.4: stop Kafka while calling the API -> the API still answers 202 (transactional outbox); events are sent
# when Kafka comes back and the transfers complete.
source "$(dirname "$0")/lib.sh"
ensure_infra
N=${N:-5}; AMT=25
start_transfer; start_account
S=$(create_account exp4-src 1000); D=$(create_account exp4-dst 0)
cleanup_kafka() { [[ "$(docker inspect -f '{{.State.Running}}' tm-kafka)" == true ]] || docker start tm-kafka >/dev/null; }
trap 'cleanup_kafka; stop_all' EXIT
step "docker stop tm-kafka"
docker stop tm-kafka >/dev/null; log "Kafka is DOWN"
step "POST $N transfers while Kafka is down"
: >"$RUN_DIR/exp4.ids"
for i in $(seq "$N"); do
  out=$(curl -s -m 20 -D - -o /dev/null -X POST "$TRANSFER_URL/api/transfers" -H 'Content-Type: application/json' -H "Idempotency-Key: exp4-$S-$i" \
    -d "{\"fromAccountId\":\"$S\",\"toAccountId\":\"$D\",\"amount\":$AMT}" | head -1)
  log "request $i -> $out"
  id=$(create_transfer "$S" "$D" "$AMT" "exp4-$S-$i")   # same key => idempotent replay, just to get the transferId
  echo "$id" >>"$RUN_DIR/exp4.ids"
done
list=$(sed "s/.*/'&'/" "$RUN_DIR/exp4.ids" | paste -sd,)
log "transfers in DB: $(sql_tr "select status || ' x' || count(*) from transfers where id in ($list) group by status" | paste -sd' ')"
unsent=$(sql_tr "select count(*) from outbox_messages o where sent_at is null and topic='transfer.requested' and convert_from(payload,'UTF8') like '%$S%'")
log "outbox rows NOT yet sent (sent_at IS NULL): $unsent; attempts/last_error: $(sql_tr "select max(attempts) || ' / ' || coalesce(left(max(last_error),80),'-') from outbox_messages where sent_at is null")"
assert_eq "outbox rows waiting for Kafka" "$N" "$unsent"
assert_eq "transfers PENDING while Kafka is down" "$N" "$(count_status "$RUN_DIR/exp4.ids" PENDING)"
sleep 5
step "docker start tm-kafka"
t0=$(date +%s); docker start tm-kafka >/dev/null; wait_kafka || die "kafka did not become healthy"; log "Kafka is UP"
wait_transfers_file "$RUN_DIR/exp4.ids" 180
log "all transfers terminal $(( $(date +%s) - t0 )) s after docker start"
assert_eq "COMPLETED" "$N" "$(count_status "$RUN_DIR/exp4.ids" COMPLETED)"
assert_eq "outbox rows still unsent" 0 "$(sql_tr "select count(*) from outbox_messages o where sent_at is null and topic='transfer.requested' and convert_from(payload,'UTF8') like '%$S%'")"
assert_eq "source balance" "$(money_add 1000 -$((N * AMT)))" "$(balance_of "$S")"
assert_true "source invariant" check_invariant "$S" 1000
finish
