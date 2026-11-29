import type { OutboxTransaction } from '@hoshinotatsuya/outbox';

/**
 * How to open an own transaction. By default `transactionKeepingFailure`
 * from `@hoshinotatsuya/pg-runtime` over the orchestrator database (`sagaTransactionRunner`).
 */
export type SagaTransactionRunner = <T>(work: (tx: OutboxTransaction) => Promise<T>) => Promise<T>;
