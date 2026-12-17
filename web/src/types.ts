export type AccountStatus = 'ACTIVE' | 'LOCKED' | 'CLOSED';
export type TransferStatus = 'PENDING' | 'DEBITED' | 'REFUNDING' | 'COMPLETED' | 'FAILED';

export interface Account {
  id: string;
  ownerName: string;
  balance: number;
  status: AccountStatus;
  version: number;
  updatedAt: string;
}

export interface LedgerEntry {
  id: string;
  accountId: string;
  transferId: string;
  amount: number;
  type: 'DEBIT' | 'CREDIT' | 'REFUND';
  createdAt: string;
}

export interface Transfer {
  id: string;
  fromAccountId: string;
  toAccountId: string;
  amount: number;
  status: TransferStatus;
  failureReason?: string | null;
  createdAt: string;
  updatedAt: string;
}

/** Payload pushed by NotificationService (SignalR `TransferUpdated`). */
export interface TransferUpdate {
  transferId: string;
  status: TransferStatus;
  reason?: string | null;
  fromAccountId?: string;
  toAccountId?: string;
  amount?: number;
  occurredAt: string;
}
