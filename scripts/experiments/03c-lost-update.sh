#!/usr/bin/env bash
# PLAN 10.3 variant C: same load as variant B, but AccountService is started with Experiments__UnsafeReadModifyWrite=true
# (read balance in C#, sleep UnsafeDelayMs, write absolute balance, no row lock) -> lost updates: the ledger no longer matches
# the balance. This script PASSES when the bug is observed. Raise UNSAFE_DELAY_MS / N if a run happens to show nothing.
export UNSAFE=1
exec "$(dirname "$0")/03b-mixed.sh"
