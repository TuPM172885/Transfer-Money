import { useCallback, useEffect, useRef, useState } from 'react';
import { createTransfer, fetchAccounts, fetchLedger, fetchTransfers } from './api';
import type { Account, LedgerEntry, Transfer, TransferUpdate } from './types';
import { mergeTransfer, mergeTransferList } from './transferMerge';
import { useTransferHub, type HubState } from './useTransferHub';

const fmt = new Intl.NumberFormat('vi-VN');
const HUB_LABEL: Record<HubState, string> = {
  connecting: 'Đang kết nối...',
  connected: 'Realtime: đã kết nối',
  reconnecting: 'Đang kết nối lại...',
  disconnected: 'Mất kết nối',
};

function StatusChip({ status }: { status: string }) {
  return <span className={`chip chip-${status.toLowerCase()}`}>{status}</span>;
}

export default function App() {
  const [accounts, setAccounts] = useState<Account[]>([]);
  const [transfers, setTransfers] = useState<Transfer[]>([]);
  const [error, setError] = useState<string | null>(null);

  const loadAccounts = useCallback(async () => {
    try {
      setAccounts(await fetchAccounts());
      setError(null);
    } catch (e) {
      setError(`Không tải được tài khoản: ${(e as Error).message}`);
    }
  }, []);

  const loadTransfers = useCallback(async () => {
    try {
      const fetched = await fetchTransfers();
      setTransfers((prev) => mergeTransferList(prev, fetched));
    } catch (e) {
      setError(`Không tải được lịch sử chuyển tiền: ${(e as Error).message}`);
    }
  }, []);

  // Merge by transferId: applying the same update twice (or out of order duplicates) gives the same result.
  const onUpdate = useCallback(
    (u: TransferUpdate) => {
      setTransfers((prev) => {
        const idx = prev.findIndex((t) => t.id === u.transferId);
        if (idx >= 0) {
          const cur = prev[idx];
          const merged = mergeTransfer(cur, {
            ...cur,
            status: u.status,
            failureReason: u.reason ?? cur.failureReason,
            updatedAt: u.occurredAt,
          });
          if (merged === cur) return prev; // stale or downgrade
          const next = [...prev];
          next[idx] = merged;
          return next;
        }
        if (!u.fromAccountId || !u.toAccountId || u.amount == null) return prev;
        const created: Transfer = {
          id: u.transferId,
          fromAccountId: u.fromAccountId,
          toAccountId: u.toAccountId,
          amount: u.amount,
          status: u.status,
          failureReason: u.reason,
          createdAt: u.occurredAt,
          updatedAt: u.occurredAt,
        };
        return [created, ...prev];
      });
      if (u.status === 'COMPLETED' || u.status === 'FAILED') void loadAccounts();
    },
    [loadAccounts],
  );

  const refreshAll = useCallback(() => {
    void loadAccounts();
    void loadTransfers();
  }, [loadAccounts, loadTransfers]);

  const hub = useTransferHub(onUpdate, refreshAll);

  useEffect(() => {
    refreshAll();
  }, [refreshAll]);

  const name = (id: string) => accounts.find((a) => a.id === id)?.ownerName ?? id.slice(0, 8);

  return (
    <div className="container">
      <header>
        <h1>Transfer Money</h1>
        <span className={`hub hub-${hub}`}>{HUB_LABEL[hub]}</span>
      </header>
      {error && <div className="error">{error}</div>}

      <section>
        <h2>
          Tài khoản <button onClick={() => void loadAccounts()}>Làm mới</button>
        </h2>
        <table>
          <thead>
            <tr>
              <th>Chủ tài khoản</th>
              <th>Số dư</th>
              <th>Trạng thái</th>
              <th>Phiên bản</th>
            </tr>
          </thead>
          <tbody>
            {accounts.map((a) => (
              <tr key={a.id}>
                <td>{a.ownerName}</td>
                <td className="num">{fmt.format(a.balance)}</td>
                <td>
                  <span className={`badge badge-${a.status.toLowerCase()}`}>{a.status}</span>
                </td>
                <td className="num">{a.version}</td>
              </tr>
            ))}
            {accounts.length === 0 && (
              <tr>
                <td colSpan={4}>Chưa có tài khoản.</td>
              </tr>
            )}
          </tbody>
        </table>
      </section>

      <TransferForm accounts={accounts} onSubmitted={() => void loadTransfers()} />

      <section>
        <h2>Lịch sử chuyển tiền</h2>
        <table>
          <thead>
            <tr>
              <th>Thời gian</th>
              <th>Từ</th>
              <th>Đến</th>
              <th>Số tiền</th>
              <th>Trạng thái</th>
              <th>Lý do</th>
            </tr>
          </thead>
          <tbody>
            {transfers.map((t) => (
              <tr key={t.id}>
                <td>{new Date(t.createdAt).toLocaleString('vi-VN')}</td>
                <td>{name(t.fromAccountId)}</td>
                <td>{name(t.toAccountId)}</td>
                <td className="num">{fmt.format(t.amount)}</td>
                <td>
                  <StatusChip status={t.status} />
                </td>
                <td>{t.status === 'FAILED' ? (t.failureReason ?? '—') : ''}</td>
              </tr>
            ))}
            {transfers.length === 0 && (
              <tr>
                <td colSpan={6}>Chưa có giao dịch.</td>
              </tr>
            )}
          </tbody>
        </table>
      </section>

      <LedgerView accounts={accounts} />
    </div>
  );
}

function TransferForm({ accounts, onSubmitted }: { accounts: Account[]; onSubmitted: () => void }) {
  const [from, setFrom] = useState('');
  const [to, setTo] = useState('');
  const [amount, setAmount] = useState('');
  const [busy, setBusy] = useState(false);
  const [fieldErrors, setFieldErrors] = useState<Record<string, string[]>>({});
  const [message, setMessage] = useState<{ kind: 'ok' | 'err'; text: string } | null>(null);

  // The key belongs to ONE logical submission. It is created when the user clicks "Gửi" and is
  // kept if the request fails with a network error (we do not know whether the server got it),
  // so a retry of the SAME submission reuses the key and cannot create a duplicate transfer.
  // It is only replaced when the user starts a brand new submission (after a definitive answer).
  const keyRef = useRef<string | null>(null);
  const lastBody = useRef<{ fromAccountId: string; toAccountId: string; amount: number } | null>(null);
  const [lastKey, setLastKey] = useState<string | null>(null);

  const send = async (key: string, body: NonNullable<typeof lastBody.current>) => {
    setBusy(true);
    setFieldErrors({});
    setMessage(null);
    try {
      const res = await createTransfer(body, key);
      if (res.ok) {
        setMessage({
          kind: 'ok',
          text: `Đã nhận yêu cầu (HTTP ${res.status}), transferId=${res.data?.transferId}, trạng thái=${res.data?.status}. Idempotent-Replayed: ${res.replayed ? 'true (phát lại, không tạo giao dịch mới)' : 'không'}`,
        });
        keyRef.current = null; // definitive success: next click is a new submission
        onSubmitted();
      } else {
        setFieldErrors(res.fieldErrors ?? {});
        setMessage({ kind: 'err', text: res.message ?? 'Lỗi' });
        if (res.status === 400) keyRef.current = null; // invalid body: user edits and resubmits as new
      }
    } catch {
      // Network error: keep keyRef so the next click retries the same submission.
      setMessage({ kind: 'err', text: 'Lỗi mạng. Bấm Gửi để thử lại với cùng Idempotency-Key.' });
    } finally {
      setBusy(false);
    }
  };

  const submit = (e: React.FormEvent) => {
    e.preventDefault();
    const body = { fromAccountId: from, toAccountId: to, amount: Number(amount) };
    const same = lastBody.current && JSON.stringify(lastBody.current) === JSON.stringify(body);
    if (!keyRef.current || !same) keyRef.current = crypto.randomUUID();
    lastBody.current = body;
    setLastKey(keyRef.current);
    void send(keyRef.current, body);
  };

  const replay = () => {
    if (lastKey && lastBody.current) void send(lastKey, lastBody.current);
  };

  const err = (f: string) => fieldErrors[f]?.map((m, i) => <div key={i} className="field-error">{m}</div>);

  return (
    <section>
      <h2>Chuyển tiền</h2>
      <form onSubmit={submit} className="form">
        <label>
          Từ tài khoản
          <select value={from} onChange={(e) => setFrom(e.target.value)}>
            <option value="">-- chọn --</option>
            {accounts.map((a) => (
              <option key={a.id} value={a.id}>
                {a.ownerName} ({fmt.format(a.balance)})
              </option>
            ))}
          </select>
          {err('fromAccountId')}
        </label>
        <label>
          Đến tài khoản
          <select value={to} onChange={(e) => setTo(e.target.value)}>
            <option value="">-- chọn --</option>
            {accounts.map((a) => (
              <option key={a.id} value={a.id}>
                {a.ownerName}
              </option>
            ))}
          </select>
          {err('toAccountId')}
        </label>
        <label>
          Số tiền
          <input type="number" min="0" step="any" value={amount} onChange={(e) => setAmount(e.target.value)} />
          {err('amount')}
        </label>
        <div className="actions">
          <button type="submit" disabled={busy}>
            Gửi
          </button>
          <button type="button" disabled={busy || !lastKey} onClick={replay} title="Debug: gửi lại đúng Idempotency-Key trước đó">
            Gửi lại cùng key
          </button>
        </div>
      </form>
      {lastKey && <div className="muted">Idempotency-Key gần nhất: <code>{lastKey}</code></div>}
      {message && <div className={message.kind === 'ok' ? 'success' : 'error'}>{message.text}</div>}
    </section>
  );
}

function LedgerView({ accounts }: { accounts: Account[] }) {
  const [id, setId] = useState('');
  const [entries, setEntries] = useState<LedgerEntry[]>([]);
  const [err, setErr] = useState<string | null>(null);

  useEffect(() => {
    if (!id) {
      setEntries([]);
      return;
    }
    let cancelled = false;
    fetchLedger(id)
      .then((r) => !cancelled && (setEntries(r), setErr(null)))
      .catch((e: Error) => !cancelled && setErr(e.message));
    return () => {
      cancelled = true;
    };
  }, [id, accounts]); // reload when accounts refresh (balances changed)

  return (
    <section>
      <h2>Sổ cái (ledger)</h2>
      <select value={id} onChange={(e) => setId(e.target.value)}>
        <option value="">-- chọn tài khoản --</option>
        {accounts.map((a) => (
          <option key={a.id} value={a.id}>
            {a.ownerName}
          </option>
        ))}
      </select>
      {err && <div className="error">{err}</div>}
      {id && (
        <table>
          <thead>
            <tr>
              <th>Thời gian</th>
              <th>Loại</th>
              <th>Số tiền</th>
              <th>Transfer</th>
            </tr>
          </thead>
          <tbody>
            {entries.map((l) => (
              <tr key={l.id}>
                <td>{new Date(l.createdAt).toLocaleString('vi-VN')}</td>
                <td>
                  <span className={`badge badge-${l.type.toLowerCase()}`}>{l.type}</span>
                </td>
                <td className="num">{fmt.format(l.amount)}</td>
                <td>
                  <code>{l.transferId.slice(0, 8)}</code>
                </td>
              </tr>
            ))}
            {entries.length === 0 && (
              <tr>
                <td colSpan={4}>Chưa có bút toán.</td>
              </tr>
            )}
          </tbody>
        </table>
      )}
    </section>
  );
}
