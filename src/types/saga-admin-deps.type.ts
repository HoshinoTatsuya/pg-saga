import type { OutboxExecutor, OutboxStore } from '@hoshinotatsuya/outbox';
import type { SagaAdminMetrics } from './saga-admin-metrics.type';

import type { SagaTableNames } from './saga-table-names.type';
import type { SagaTransactionRunner } from './saga-transaction-runner.type';

/** Dependencies of manual repair. */
export interface SagaAdminDeps {
  readonly db: OutboxExecutor;
  /** An own transaction: `sagaTransactionRunner(db)` or `withPgTransaction` from `@hoshinotatsuya/outbox/pg`. */
  readonly transaction: SagaTransactionRunner;
  /** The outbox of the same database: a manual retry writes the compensation command to it. */
  readonly outbox?: Pick<OutboxStore, 'enqueue'>;
  readonly tables: SagaTableNames;
  /**
   * The command type, the same as the orchestrator's (`orchestrator.eventTypes.command`).
   * Required by `retry` (without it, a refusal before the write); other operations do not need it.
   */
  readonly commandEventType?: string;
  readonly clock?: () => Date;
  /** Hooks of manual actions (after commit). */
  readonly metrics?: SagaAdminMetrics;
}
