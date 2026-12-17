#!/usr/bin/env bash
# Idempotently creates all Kafka topics.
# Keep in sync with src/Shared/Contracts/Topics.cs (Topics.All) and docs/PLAN.md section 4.
set -euo pipefail

cd "$(dirname "$0")/.."

KAFKA_TOPICS="/opt/kafka/bin/kafka-topics.sh"
BOOTSTRAP="localhost:9092"

# name:partitions
TOPICS=(
  "transfer.requested:3"
  "account.credit-requested:3"
  "account.refund-requested:3"
  "account.debited:3"
  "account.credited:3"
  "account.debit-failed:3"
  "account.credit-failed:3"
  "account.refunded:3"
  "transfer.completed:3"
  "transfer.failed:3"
  "transfer.requested.retry:1"
  "transfer.requested.dlq:1"
  "account.credit-requested.retry:1"
  "account.credit-requested.dlq:1"
  "account.refund-requested.retry:1"
  "account.refund-requested.dlq:1"
  "account.debited.retry:1"
  "account.debited.dlq:1"
  "account.debit-failed.retry:1"
  "account.debit-failed.dlq:1"
  "account.credited.retry:1"
  "account.credited.dlq:1"
  "account.credit-failed.retry:1"
  "account.credit-failed.dlq:1"
  "account.refunded.retry:1"
  "account.refunded.dlq:1"
  "transfer.completed.retry:1"
  "transfer.completed.dlq:1"
  "transfer.failed.retry:1"
  "transfer.failed.dlq:1"
  # phase-1 demo topic
  "demo.hello:3"
)

# Fail fast if the kafka container is not running/healthy.
status="$(docker inspect -f '{{.State.Status}} {{if .State.Health}}{{.State.Health.Status}}{{end}}' tm-kafka 2>/dev/null || true)"
if [[ "$status" != "running healthy" ]]; then
  echo "ERROR: kafka container 'tm-kafka' is not running and healthy (state: '${status:-not found}')." >&2
  echo "Run 'docker compose up -d --wait' first." >&2
  exit 1
fi

for entry in "${TOPICS[@]}"; do
  name="${entry%%:*}"
  partitions="${entry##*:}"
  docker compose exec -T kafka "$KAFKA_TOPICS" --bootstrap-server "$BOOTSTRAP" \
    --create --if-not-exists --topic "$name" --partitions "$partitions" --replication-factor 1

  # --if-not-exists silently keeps an existing topic; verify the partition count matches.
  actual="$(docker compose exec -T kafka "$KAFKA_TOPICS" --bootstrap-server "$BOOTSTRAP" \
    --describe --topic "$name" | grep -o 'PartitionCount: *[0-9]*' | head -n1 | grep -o '[0-9]*$')"
  if [[ "$actual" != "$partitions" ]]; then
    echo "ERROR: topic '$name' has ${actual:-unknown} partitions, expected $partitions." >&2
    echo "Delete the topic (or run 'make reset') and re-run this script." >&2
    exit 1
  fi
done

echo "Topics ready."
