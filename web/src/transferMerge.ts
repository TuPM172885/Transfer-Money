import type { Transfer, TransferStatus } from './types';

/** Progress rank of a status. COMPLETED and FAILED are final (same top rank). */
const RANK: Record<TransferStatus, number> = {
  PENDING: 0,
  DEBITED: 1,
  REFUNDING: 2,
  COMPLETED: 3,
  FAILED: 3,
};

const isFinal = (s: TransferStatus) => RANK[s] === 3;

/**
 * Single rule used by both SignalR pushes and HTTP fetches: decide whether `incoming` may replace `cur`.
 * Higher rank always wins, lower rank never does, final states are never overwritten.
 * The timestamp is only a tie-breaker inside the same (non-final) rank, because the two
 * sources are different services with different clocks.
 */
export function shouldApply(
  cur: { status: TransferStatus; updatedAt: string },
  incoming: { status: TransferStatus; updatedAt: string },
): boolean {
  if (isFinal(cur.status)) return false;
  const diff = RANK[incoming.status] - RANK[cur.status];
  if (diff !== 0) return diff > 0;
  return new Date(incoming.updatedAt).getTime() >= new Date(cur.updatedAt).getTime();
}

/** Returns the winning row (the same `cur` reference when nothing changes). */
export function mergeTransfer(cur: Transfer, incoming: Transfer): Transfer {
  if (!shouldApply(cur, incoming)) return cur;
  return { ...cur, ...incoming, failureReason: incoming.failureReason ?? cur.failureReason };
}

/** Merges a fetched list into the current state per id; never downgrades, never drops push-only rows. */
export function mergeTransferList(prev: Transfer[], fetched: Transfer[]): Transfer[] {
  const byId = new Map(prev.map((t) => [t.id, t]));
  for (const f of fetched) {
    const cur = byId.get(f.id);
    byId.set(f.id, cur ? mergeTransfer(cur, f) : f);
  }
  return [...byId.values()].sort((a, b) => new Date(b.createdAt).getTime() - new Date(a.createdAt).getTime());
}
