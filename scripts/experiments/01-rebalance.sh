#!/usr/bin/env bash
# PLAN 10.1: 1 -> 2 -> 3 -> 4 AccountService instances on a 3-partition topic; watch the rebalance. The 4th instance is idle.
source "$(dirname "$0")/lib.sh"
ensure_infra
G=account-service.transfer-requested
show() { group_describe "$G" | awk 'NR==1 || $3 ~ /^[0-9]+$/ {printf "  %-8s p%-2s cur=%-5s end=%-5s lag=%-4s member=%s host=%s\n", $2, $3, $4, $5, $6, substr($7,length($7)-11), $8}'; }
step "1 instance (:5002)"
start_account
wait_group_assignment "$G" 1 60; show
for n in 2 3 4; do
  port=$((5002 + (n - 1) * 10))
  step "instance #$n (:$port)"
  start_service "account-$n" AccountService "$port"
  expected=$n; ((n > 3)) && expected=3
  wait_group_assignment "$G" "$expected" 60; sleep 2; show
  log "members (member id / host / #partitions):"; group_members "$G" | awk 'NR>2 {print "  " $2, $3, "partitions=" $5 " " $7}'
  assert_eq "distinct consumers holding a partition with $n instance(s)" "$expected" \
    "$(group_describe "$G" | awk 'NR>1 && $3 ~ /^[0-9]+$/ && $7!="-" {print $7}' | sort -u | wc -l)"
done
total=$(group_members "$G" | awk 'NR>2' | wc -l)
assert_eq "members in group (4 instances, 3 partitions)" 4 "$total"
log "idle member(s) (#PARTITIONS = 0):"; group_members "$G" | awk 'NR>2 && $5==0 {print "  " $2, $3}'
assert_eq "idle members" 1 "$(group_members "$G" | awk 'NR>2 && $5==0' | wc -l)"
step "kill -9 instance #2 -> its partition moves to someone else (session timeout ~45s, so be patient)"
stop_service account-2 KILL
sleep 3
wait_group_assignment "$G" 3 90 && log "rebalanced: 3 consumers hold the 3 partitions again (the idle one took over)"; show
log "retry groups have 1 partition each (account-service.transfer-requested-retry):"; group_members account-service.transfer-requested-retry | awk 'NR>2 {print "  " $2, $3, "partitions=" $5 " " $7}'
finish
