#!/usr/bin/env bash
# PLAN 10.3 variant A: random key for transfer.requested (Experiments__RandomTransferRequestedKey=true on TransferService)
# -> the debits of ONE account spread over the 3 partitions (compare the per-partition end offsets), the set of rejected
# transfers differs from the base run, but balance, ledger and the 50/50 split stay correct (ADR 0002).
export TRANSFER_ENV_ONE=Experiments__RandomTransferRequestedKey=true
exec "$(dirname "$0")/03-parallel-base.sh"
