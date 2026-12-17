import { useEffect, useState } from 'react';
import * as signalR from '@microsoft/signalr';
import type { TransferUpdate } from './types';

export type HubState = 'connecting' | 'connected' | 'reconnecting' | 'disconnected';

/** Keeps one SignalR connection alive (automatic reconnect) and forwards TransferUpdated events. */
export function useTransferHub(onUpdate: (u: TransferUpdate) => void, onReconnected: () => void) {
  const [state, setState] = useState<HubState>('connecting');

  useEffect(() => {
    const base = import.meta.env.VITE_API_URL ?? '';
    const conn = new signalR.HubConnectionBuilder()
      .withUrl(`${base}/hubs/transfers`)
      .withAutomaticReconnect([0, 1000, 3000, 5000, 10000])
      .build();

    conn.on('TransferUpdated', (u: TransferUpdate) => onUpdate(u));
    conn.onreconnecting(() => setState('reconnecting'));
    conn.onreconnected(() => {
      setState('connected');
      onReconnected(); // events may have been missed while offline
    });
    conn.onclose(() => setState('disconnected'));

    let cancelled = false;
    // withAutomaticReconnect does not cover the FIRST connect, so retry it manually.
    const start = async () => {
      while (!cancelled) {
        try {
          await conn.start();
          if (!cancelled) setState('connected');
          return;
        } catch {
          if (cancelled) return;
          setState('disconnected');
          await new Promise((r) => setTimeout(r, 3000));
        }
      }
    };
    void start();

    return () => {
      cancelled = true;
      void conn.stop();
    };
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, []);

  return state;
}
