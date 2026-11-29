import type { OutboxExecutor, OutboxInbox, OutboxStore } from '@hoshinotatsuya/outbox';

import type { SagaEventTypes } from './saga-event-types.type';
import type { SagaLogger } from './saga-logger.type';
import type { SagaMetrics } from './saga-metrics.type';
import type { SagaTableNames } from './saga-table-names.type';
import type { SagaTransactionRunner } from './saga-transaction-runner.type';

/** Orchestrator dependencies. */
export interface SagaOrchestratorDeps {
  /** A drizzle database over a pool (`drizzle({ client: pool })`): reading and, without `transaction`, own transactions. */
  readonly db: OutboxExecutor;
  /**
   * The outbox store of the same database: commands, timers and replies are written to it. Its
   * `config.deliveryTimeoutMs` is the delivery ceiling of the relay built over it:
   * local steps are checked against it; merge rules (`config.coalescing`)
   * are not for saga event types.
   */
  readonly outbox: Pick<OutboxStore, 'enqueue' | 'config'>;
  /** The inbox of the same database: every saga message is applied once. */
  readonly inbox: Pick<OutboxInbox, 'once'>;
  readonly tables: SagaTableNames;
  /** An own transaction; `sagaTransactionRunner(db, { lockTimeoutMs })` by default. */
  readonly transaction?: SagaTransactionRunner;
  /** The lock wait ceiling in the own transaction in ms (without `transaction`). */
  readonly lockTimeoutMs?: number;
  /** The inbox consumer; `saga` by default. */
  readonly consumer?: string;
  readonly eventTypes?: Partial<SagaEventTypes>;
  readonly metrics?: SagaMetrics;
  readonly logger?: SagaLogger;
  /** The process clock; `new Date()` by default. */
  readonly clock?: () => Date;
  /** The source of the random part of the pause; `Math.random` by default. */
  readonly random?: () => number;
}
