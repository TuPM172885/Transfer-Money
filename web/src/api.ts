import type { Account, LedgerEntry, Transfer } from './types';

const BASE = import.meta.env.VITE_API_URL ?? '';

export interface ApiResult<T> {
  ok: boolean;
  status: number;
  data?: T;
  /** field -> messages, from ASP.NET ValidationProblem */
  fieldErrors?: Record<string, string[]>;
  message?: string;
  replayed: boolean;
}

async function getJson<T>(path: string): Promise<T> {
  const res = await fetch(BASE + path);
  if (!res.ok) throw new Error(`${path} -> HTTP ${res.status}`);
  return (await res.json()) as T;
}

export const fetchAccounts = () => getJson<Account[]>('/api/accounts');
export const fetchLedger = (id: string) => getJson<LedgerEntry[]>(`/api/accounts/${id}/ledger`);
export const fetchTransfers = () => getJson<Transfer[]>('/api/transfers?limit=50');

export interface CreateTransferBody {
  fromAccountId: string;
  toAccountId: string;
  amount: number;
}

const STATUS_MESSAGES: Record<number, string> = {
  409: 'Yêu cầu cùng Idempotency-Key đang được xử lý (409).',
  422: 'Idempotency-Key đã dùng với nội dung khác (422).',
  503: 'Dịch vụ tạm thời không khả dụng (503).',
};

/** POST /api/transfers. Network errors throw (caller keeps the same key for retry). */
export async function createTransfer(
  body: CreateTransferBody,
  idempotencyKey: string,
): Promise<ApiResult<{ transferId: string; status: string }>> {
  const res = await fetch(`${BASE}/api/transfers`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json', 'Idempotency-Key': idempotencyKey },
    body: JSON.stringify(body),
  });
  const replayed = res.headers.get('Idempotent-Replayed') === 'true';
  let json: unknown = undefined;
  try {
    json = await res.json();
  } catch {
    /* empty body */
  }
  if (res.ok) {
    return { ok: true, status: res.status, data: json as { transferId: string; status: string }, replayed };
  }
  const errs = (json as { errors?: Record<string, string[]> } | undefined)?.errors;
  return {
    ok: false,
    status: res.status,
    fieldErrors: errs,
    message: STATUS_MESSAGES[res.status] ?? `Lỗi HTTP ${res.status}`,
    replayed,
  };
}
