#!/usr/bin/env bash
# PLAN 10.7: consumer lag. AccountService handlers sleep (Experiments__ConsumerDelayMs) -> messages pile up, lag grows;
# remove the delay (restart) -> lag drains. Observed with kafka-consumer-groups --describe instead of Kafka UI
# (http://localhost:8080 -> Consumers shows the same numbers; CLI used because this script must run headless).
source "$(dirname "$0")/lib.sh"
ensure_infra
N=${N:-60}; DELAY=${DELAY:-800}
G1=account-service.transfer-requested; G2=account-service.account-credit-requested
start_transfer; start_account Experiments__ConsumerDelayMs="$DELAY"
step "create $N source accounts and send $N transfers at once"
D=$(create_account exp7-dst 0)
: >"$RUN_DIR/exp7.specs"; for i in $(seq "$N"); do echo "$(create_account exp7-src-$i 100) $D 10" >>"$RUN_DIR/exp7.specs"; done
t0=$(date +%s)
batch_transfers 20 <"$RUN_DIR/exp7.specs" > "$RUN_DIR/exp7.ids"
peak=0; samples=()
sample() { local a b; a=$(group_lag $G1); b=$(group_lag $G2); ((a + b > peak)) && peak=$((a + b)); printf '  t=+%3ds  lag %-34s %3d   lag %-36s %3d\n' $(($(date +%s) - t0)) "$G1" "$a" "$G2" "$b"; }
step "lag with DELAY=${DELAY} ms per message (sampled every ~3 s, 6 samples)"
for _ in 1 2 3 4 5 6; do sample; sleep 1; done
log "peak total lag: $peak"
assert_true "lag built up (peak > 10)" test "$peak" -gt 10
step "restart AccountService WITHOUT the delay -> lag should drain"
stop_service account; start_account
for _ in $(seq 12); do sample; [[ "$(group_lag $G1)$(group_lag $G2)" == 00 ]] && break; sleep 2; done
wait_transfers_file "$RUN_DIR/exp7.ids" 120
assert_eq "final lag $G1" 0 "$(group_lag $G1)"
assert_eq "final lag $G2" 0 "$(group_lag $G2)"
assert_eq "dest balance" "$((N * 10))" "$(balance_of "$D")"
finish
