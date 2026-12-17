import { useEffect, useState } from 'react';
import * as signalR from '@microsoft/signalr';
import type { TransferUpdate } from './types';

export type HubState = 'connecting' | 'connected' | 'reconnecting' | 'disconnected';

// Never returns null, so the client keeps retrying forever (backoff capped at 10s).
const retryForever: signalR.IRetryPolicy = {
  nextRetryDelayInMilliseconds: ({ previousRetryCount }) => [0, 1000, 3000, 5000][previousRetryCount] ?? 10000,
};

/** Keeps one SignalR connection alive (automatic reconnect) and forwards TransferUpdated events. */
export function useTransferHub(onUpdate: (u: TransferUpdate) => void, onReconnected: () => void) {
  const [state, setState] = useState<HubState>('connecting');

  useEffect(() => {
    const base = import.meta.env.VITE_API_URL ?? '';
    const conn = new signalR.HubConnectionBuilder()
      .withUrl(`${base}/hubs/transfers`)
      .withAutomaticReconnect(retryForever)
      .build();

    conn.on('TransferUpdated', (u: TransferUpdate) => onUpdate(u));
    conn.onreconnecting(() => setState('reconnecting'));
    conn.onreconnected(() => {
      setState('connected');
      onReconnected(); // events may have been missed while offline
    });

    let cancelled = false;
    // withAutomaticReconnect does not cover the FIRST connect, so retry it manually.
    const start = async () => {
      while (!cancelled) {
        try {
          await conn.start();
          if (cancelled) return;
          setState('connected');
          onReconnected(); // updates may have been missed before the first connect succeeded
          return;
        } catch {
          if (cancelled) return;
          setState('disconnected');
          await new Promise((r) => setTimeout(r, 3000));
        }
      }
    };
    // Safety net: if the connection is closed anyway (e.g. server rejected it), start over unless unmounted.
    conn.onclose(() => {
      if (cancelled) return;
      setState('disconnected');
      void start();
    });
    void start();

    return () => {
      cancelled = true;
      void conn.stop();
    };
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, []);

  return state;
}
