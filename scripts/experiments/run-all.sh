#!/usr/bin/env bash
# Runs every experiment in order and prints a summary. 05c takes ~3 minutes (real ADR 0004 delays); set SHORT=1 to speed it up.
# 06 goes last: it replays the whole history through the inbox.
cd "$(dirname "$0")" || exit 2
results=()
for s in 01-rebalance 02-kill-consumer 03-parallel-base 03a-random-key 03b-mixed 03c-lost-update 04-kafka-down \
         05a-poison 05b-transient-postgres 05c-permanent-failure 05d-replay 05e-compensation 07-consumer-lag 06-reset-offsets; do
  echo "################ $s"
  ./"$s".sh; results+=("$s: exit $?")
done
printf '\n%s\n' "${results[@]}"
