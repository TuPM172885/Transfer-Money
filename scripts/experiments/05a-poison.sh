#!/usr/bin/env bash
# PLAN 10.5 (a): poison messages on transfer.requested go straight to transfer.requested.dlq (x-retry-count=0,
# x-error-type=System.Text.Json.JsonException) and the partition keeps flowing.
source "$(dirname "$0")/lib.sh"
ensure_infra
start_transfer; start_account
DLQ=transfer.requested.dlq
base=$(topic_end_offset $DLQ); log "DLQ end offset before: $base"
step "produce 3 poison messages on transfer.requested (key=poison-key -> one partition)"
produce_raw transfer.requested poison-key '{this is not json'
produce_raw transfer.requested poison-key '{"eventType":"TransferRequested","occurredAt":"2026-01-01T00:00:00Z","correlationId":"8d1c2f2e-0000-4000-8000-000000000001","fromAccountId":"11111111-1111-1111-1111-111111111111","toAccountId":"22222222-2222-2222-2222-222222222222","amount":1}'
produce_raw transfer.requested poison-key '{"eventId":"8d1c2f2e-0000-4000-8000-000000000002","eventType":"NoSuchEvent","occurredAt":"2026-01-01T00:00:00Z","correlationId":"8d1c2f2e-0000-4000-8000-000000000003"}'
step "then a VALID transfer right after: the partition must not be blocked"
S=$(create_account exp5a-src 100); D=$(create_account exp5a-dst 0)
t0=$(date +%s.%N); id=$(create_transfer "$S" "$D" 10); st=$(wait_transfer "$id" 30)
log "valid transfer $id -> $st in $(awk -v a="$t0" -v b="$(date +%s.%N)" 'BEGIN{printf "%.1f", b-a}') s"
wait_topic_grows $DLQ $((base + 2)) 30
step "DLQ content from offset $base (timestamp, headers, key, value)"
dump_topic $DLQ 0 "$base" 3 8000 | cut -c1-900 | tee "$RUN_DIR/05a.dump"
assert_eq "new DLQ messages" 3 "$(( $(topic_end_offset $DLQ) - base ))"
assert_eq "valid transfer status" COMPLETED "$st"
assert_eq "x-retry-count=0 on all three" 3 "$(grep -c 'x-retry-count:0' "$RUN_DIR/05a.dump")"
assert_true "x-error-type JsonException present" grep -q 'x-error-type:System.Text.Json.JsonException' "$RUN_DIR/05a.dump"
assert_true "x-original-topic=transfer.requested present" grep -q 'x-original-topic:transfer.requested' "$RUN_DIR/05a.dump"
assert_true "x-consumer-group present" grep -q 'x-consumer-group:account-service.transfer-requested' "$RUN_DIR/05a.dump"
finish
