#!/usr/bin/env bash
# Shared helpers for the experiments in docs/PLAN.md section 10. Source it: `source "$(dirname "$0")/lib.sh"`.
# Needs: docker (containers tm-kafka, tm-postgres from `make up`), dotnet, curl, jq.
# Logs of the services started here go to scripts/experiments/.logs/<tag>.log (ignored by git via *.log);
# pid files go to $TM_RUN_DIR (default /tmp/tm-experiments).

EXP_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$EXP_DIR/../.." && pwd)"
LOG_DIR="$EXP_DIR/.logs"
RUN_DIR="${TM_RUN_DIR:-/tmp/tm-experiments}"
PG_USER="${POSTGRES_USER:-postgres}"
BOOTSTRAP="localhost:9092"
TRANSFER_URL="http://localhost:5001"
ACCOUNT_URL="http://localhost:5002"

# Fixed demo accounts (src/AccountService/Data/DemoAccounts.cs).
ALICE=11111111-1111-1111-1111-111111111111
BOB=22222222-2222-2222-2222-222222222222
CAROL=33333333-3333-3333-3333-333333333333
DAVE=44444444-4444-4444-4444-444444444444   # LOCKED

# Shorter retry delays (ADR 0004 default is 5 s, 30 s, 2 min). Use "${SHORT_RETRY_ENV[@]}" with start_account/start_transfer.
SHORT_RETRY_ENV=(Kafka__Retry__RetryDelays__0=00:00:02 Kafka__Retry__RetryDelays__1=00:00:04 Kafka__Retry__RetryDelays__2=00:00:06)

mkdir -p "$LOG_DIR" "$RUN_DIR"
STARTED_TAGS=()
FAILS=0

log()  { printf '[%s] %s\n' "$(date +%H:%M:%S)" "$*"; }
step() { printf '\n[%s] === %s\n' "$(date +%H:%M:%S)" "$*"; }
die()  { log "ERROR: $*"; exit 2; }

# assert_eq <description> <expected> <actual>  (numeric compare when both look like numbers)
assert_eq() {
  local desc=$1 exp=$2 act=$3 same=0
  if [[ "$exp" =~ ^-?[0-9]+(\.[0-9]+)?$ && "$act" =~ ^-?[0-9]+(\.[0-9]+)?$ ]]; then
    awk -v a="$exp" -v b="$act" 'BEGIN{exit !(a==b)}' && same=1
  else
    [[ "$exp" == "$act" ]] && same=1
  fi
  if ((same)); then log "PASS  $desc (= $act)"; else log "FAIL  $desc: expected '$exp', got '$act'"; FAILS=$((FAILS + 1)); fi
}
# assert_true <description> <command...>
assert_true() {
  local desc=$1; shift
  if "$@"; then log "PASS  $desc"; else log "FAIL  $desc"; FAILS=$((FAILS + 1)); fi
}
finish() {
  if ((FAILS == 0)); then log "RESULT: all expectations matched"; else log "RESULT: $FAILS expectation(s) NOT matched"; fi
  exit "$FAILS"
}

# ---------------------------------------------------------------- infra
ensure_infra() {
  for c in tm-kafka tm-postgres tm-redis; do
    [[ "$(docker inspect -f '{{.State.Health.Status}}' "$c" 2>/dev/null)" == healthy ]] || die "container $c is not healthy. Run 'make up' first."
  done
  for p in 5001 5002 5003 5012 5022 5032; do
    curl -sf -m 1 "http://localhost:$p/health" >/dev/null 2>&1 && die "port $p is already serving; stop that service first."
  done
}

build_once() {
  [[ -n "${TM_BUILT:-}" ]] && return 0
  log "dotnet build (once; services are then started with --no-build)"
  local p
  for p in src/AccountService src/TransferService src/NotificationService tools/DlqReplay; do
    (cd "$ROOT" && dotnet build "$p" -v q --nologo 2>&1 | tail -2) || die "build of $p failed"
  done
  export TM_BUILT=1
}

# start_service <tag> <project dir name under src/> <port> [VAR=value ...]
start_service() {
  local tag=$1 proj=$2 port=$3; shift 3
  build_once
  local logf="$LOG_DIR/$tag.log"
  : >"$logf"
  # setsid + exec: the pid in the pid file is the session/process-group leader, so kill -- -pid reaches dotnet run and the app.
  (cd "$ROOT" && setsid bash -c 'echo $$ >"$1"; shift; exec env "$@"' _ "$RUN_DIR/$tag.pid" "$@" \
    dotnet run --project "src/$proj" --no-build --no-launch-profile --urls "http://localhost:$port" >"$logf" 2>&1 </dev/null &)
  sleep 0.5
  STARTED_TAGS+=("$tag")
  wait_health "$port" 90 || { tail -20 "$logf"; die "$tag did not become healthy"; }
  log "started $tag ($proj) on :$port pid $(cat "$RUN_DIR/$tag.pid") log=$logf ${*:+env: $*}"
}
start_transfer()     { start_service "${TAG_PREFIX:-}transfer" TransferService 5001 "$@"; }
start_account()      { start_service "${TAG_PREFIX:-}account" AccountService 5002 "$@"; }
start_notification() { start_service "${TAG_PREFIX:-}notification" NotificationService 5003 "$@"; }

wait_health() { # port timeout_s
  local port=$1 t=${2:-60} i
  for ((i = 0; i < t; i++)); do curl -sf -m 1 "http://localhost:$port/health" >/dev/null 2>&1 && return 0; sleep 1; done
  return 1
}

# stop_service <tag> [KILL]  -- TERM (graceful) by default, KILL = kill -9 (simulates a crash). Kills the whole process group.
stop_service() {
  local tag=$1 sig=${2:-TERM} pidf="$RUN_DIR/$1.pid" pid i
  [[ -f "$pidf" ]] || return 0
  pid=$(cat "$pidf")
  kill -"$sig" -- "-$pid" 2>/dev/null || kill -"$sig" "$pid" 2>/dev/null
  if [[ "$sig" == TERM ]]; then
    for ((i = 0; i < 30; i++)); do kill -0 "$pid" 2>/dev/null || break; sleep 0.5; done
    kill -KILL -- "-$pid" 2>/dev/null
  else
    sleep 1
  fi
  rm -f "$pidf"
  log "stopped $tag ($sig)"
}
stop_all() {
  local t
  trap - EXIT
  for t in "${STARTED_TAGS[@]:-}"; do [[ -n "$t" ]] && stop_service "$t"; done
}
trap stop_all EXIT
trap 'exit 130' INT TERM

# ---------------------------------------------------------------- postgres
sql_acc() { docker exec -i tm-postgres psql -U "$PG_USER" -d account_db -tAq -v ON_ERROR_STOP=1 -c "$1"; }
sql_tr()  { docker exec -i tm-postgres psql -U "$PG_USER" -d transfer_db -tAq -v ON_ERROR_STOP=1 -c "$1"; }

# ---------------------------------------------------------------- accounts and transfers
create_account() { # name initial_balance -> id
  curl -sf -X POST "$ACCOUNT_URL/api/accounts" -H 'Content-Type: application/json' \
    -d "{\"ownerName\":\"$1\",\"initialBalance\":$2}" | jq -r .id
}
balance_of() { sql_acc "select balance from accounts where id='$1'"; }   # straight from Postgres (bypasses the Redis cache)
version_of() { sql_acc "select version from accounts where id='$1'"; }
ledger_net() { sql_acc "select coalesce(sum(case type when 'DEBIT' then -amount else amount end),0) from ledger_entries where account_id='$1'"; }
ledger_count() { sql_acc "select count(*) from ledger_entries where account_id='$1' ${2:+and type='$2'}"; }
money_add() { awk -v a="$1" -v b="$2" 'BEGIN{printf "%.2f", a+b}'; }

# check_invariant <accountId> <initialBalance>: balance must equal initial + sum(ledger). Returns 1 on mismatch.
check_invariant() {
  local id=$1 init=$2 bal net exp
  bal=$(balance_of "$id"); net=$(ledger_net "$id"); exp=$(money_add "$init" "$net")
  if awk -v a="$bal" -v b="$exp" 'BEGIN{exit !(a==b)}'; then
    log "invariant OK        $id balance=$bal = initial $init + ledger $net"
    return 0
  fi
  log "invariant VIOLATED  $id balance=$bal but initial $init + ledger $net = $exp  (diff $(awk -v a="$bal" -v b="$exp" 'BEGIN{printf "%.2f", a-b}'))"
  return 1
}

# create_transfer <from> <to> <amount> [idempotency-key] -> transferId on stdout. Retries a few times on 503.
create_transfer() {
  local key=${4:-$(cat /proc/sys/kernel/random/uuid)} out code i
  for i in 1 2 3 4 5 6; do
    out=$(curl -s -m 20 -w '\n%{http_code}' -X POST "$TRANSFER_URL/api/transfers" -H 'Content-Type: application/json' \
      -H "Idempotency-Key: $key" -d "{\"fromAccountId\":\"$1\",\"toAccountId\":\"$2\",\"amount\":$3}")
    code=${out##*$'\n'}
    if [[ "$code" == 202 || "$code" == 200 ]]; then printf '%s\n' "${out%$'\n'*}" | jq -r .transferId; return 0; fi
    [[ "$code" == 503 || "$code" == 000 ]] && { sleep 0.5; continue; }
    echo "create_transfer failed: HTTP $code ${out%$'\n'*}" >&2; return 1
  done
  return 1
}
export -f create_transfer
export TRANSFER_URL

# batch_transfers <concurrency>: reads lines "from to amount" on stdin, runs create_transfer in parallel, prints transferIds.
batch_transfers() { xargs -P "$1" -L1 bash -c 'create_transfer "$@"' _; }

transfer_status() { curl -s "$TRANSFER_URL/api/transfers/$1" | jq -r .status; }
transfer_json()   { curl -s "$TRANSFER_URL/api/transfers/$1"; }

# wait_transfer <id> [timeout_s] -> prints terminal status (COMPLETED/FAILED) or TIMEOUT(<last>)
wait_transfer() {
  local id=$1 t=${2:-60} i s=""
  for ((i = 0; i < t * 5; i++)); do
    s=$(transfer_status "$id")
    [[ "$s" == COMPLETED || "$s" == FAILED ]] && { echo "$s"; return 0; }
    sleep 0.2
  done
  echo "TIMEOUT($s)"; return 1
}

# wait_transfers_file <file with ids> [timeout_s]: waits (via transfer_db) until all are COMPLETED/FAILED; prints "STATUS count" lines.
wait_transfers_file() {
  local f=$1 t=${2:-120} i list pending
  list=$(sed "s/.*/'&'/" "$f" | paste -sd,)
  for ((i = 0; i < t; i++)); do
    pending=$(sql_tr "select count(*) from transfers where id in ($list) and status not in ('COMPLETED','FAILED')")
    [[ "$pending" == 0 ]] && break
    sleep 1
  done
  sql_tr "select status || ' ' || count(*) from transfers where id in ($list) group by status order by status"
  [[ "$pending" == 0 ]]
}
count_status() { # file status
  local list; list=$(sed "s/.*/'&'/" "$1" | paste -sd,)
  sql_tr "select count(*) from transfers where id in ($list) and status='$2'"
}

# ---------------------------------------------------------------- kafka (CLI inside the tm-kafka container)
kafka_sh() { local s=$1; shift; docker exec -i tm-kafka "/opt/kafka/bin/$s" "$@"; }
groups_cli() { kafka_sh kafka-consumer-groups.sh --bootstrap-server localhost:9092 "$@" 2>/dev/null; }
group_describe() { groups_cli --describe --group "$1"; }
group_members()  { groups_cli --describe --group "$1" --members --verbose; }
group_lag() { # group [topic] -> total lag
  group_describe "$1" | awk -v t="${2:-}" 'NR>1 && $3 ~ /^[0-9]+$/ && (t=="" || $2==t) && $6 ~ /^[0-9]+$/ {s+=$6} END{print s+0}'
}
topic_end_offset() { # topic [partition] -> sum over partitions, or the single partition
  kafka_sh kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic "$1" ${2:+--partitions "$2"} 2>/dev/null \
    | awk -F: '{s+=$3} END{print s+0}'
}
topic_offsets() { kafka_sh kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic "$1" 2>/dev/null | paste -sd' '; }

# produce_raw <topic> <key> <value>
produce_raw() {
  printf '%s|%s\n' "$2" "$3" | kafka_sh kafka-console-producer.sh --bootstrap-server localhost:9092 --topic "$1" \
    --property parse.key=true --property 'key.separator=|' 2>/dev/null
}
# dump_topic <topic> <partition> <from_offset> [max_messages] [timeout_ms]: prints "timestamp<TAB>headers<TAB>key<TAB>value"
dump_topic() {
  kafka_sh kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic "$1" --partition "$2" --offset "$3" \
    --max-messages "${4:-100}" --timeout-ms "${5:-8000}" \
    --property print.timestamp=true --property print.headers=true --property print.key=true --property print.offset=true 2>/dev/null
}
# wait_topic_grows <topic> <baseline_end_offset> [timeout_s]
wait_topic_grows() {
  local i; for ((i = 0; i < ${3:-60}; i++)); do [[ "$(topic_end_offset "$1")" -gt "$2" ]] && return 0; sleep 1; done; return 1
}
# wait_group_assignment <group> <expected_distinct_consumers> [timeout_s]
wait_group_assignment() {
  local g=$1 n=$2 i c
  for ((i = 0; i < ${3:-60}; i++)); do
    c=$(group_describe "$g" | awk 'NR>1 && $3 ~ /^[0-9]+$/ && $7 != "-" {print $7}' | sort -u | wc -l)
    [[ "$c" == "$n" ]] && return 0
    sleep 1
  done
  return 1
}

# dlq_replay_tool <args...>: tools/DlqReplay
dlq_tool() { (cd "$ROOT" && dotnet run --project tools/DlqReplay --no-build -- "$@" 2>&1); }

# kill_postgres / start_postgres (docker stop/start tm-postgres)
wait_pg() { local i; for ((i = 0; i < 60; i++)); do [[ "$(docker inspect -f '{{.State.Health.Status}}' tm-postgres)" == healthy ]] && return 0; sleep 1; done; return 1; }
wait_kafka() { local i; for ((i = 0; i < 90; i++)); do [[ "$(docker inspect -f '{{.State.Health.Status}}' tm-kafka)" == healthy ]] && return 0; sleep 1; done; return 1; }
