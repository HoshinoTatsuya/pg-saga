import type { OutboxExecutor, OutboxStore } from '@hoshinotatsuya/outbox';

import type { SagaLogger } from './saga-logger.type';
import type { SagaMetrics } from './saga-metrics.type';
import type { SagaTableNames } from './saga-table-names.type';
import type { SagaTransactionRunner } from './saga-transaction-runner.type';

/** Dependencies of the watch (`SagaStallWatch`). */
export interface SagaStallWatchDeps {
  readonly db: OutboxExecutor;
  /** An own transaction for moving to `blocked` (`sagaTransactionRunner(db)`): the instance row is under a lock. */
  readonly transaction: SagaTransactionRunner;
  /** The outbox of the same database the orchestrator writes to: the DEAD of the expected message is looked up by its id. */
  readonly outbox: Pick<OutboxStore, 'deadLetters'>;
  readonly tables: SagaTableNames;
  /**
   * The `stalled` threshold in ms: an active instance has not moved for longer (after `wake_at`),
   * and there is no DEAD of its message. Longer than the longest step with retry pauses and
   * the worst relay lag.
   */
  readonly stalledAfterMs: number;
  /**
   * From what idle time to check the DEAD of the expected message, ms (0 by default:
   * any motionless one after `wake_at`). A DEAD before the outbox attempts are exhausted
   * does not happen: the threshold only narrows the selection of a pass.
   */
  readonly blockAfterMs?: number;
  /** Instances per pass (100 by default): the selection goes around the circle by a cursor. */
  readonly batchSize?: number;
  /** The `blocked` and `stalled` hooks (the watch does not call the others). */
  readonly metrics?: Pick<SagaMetrics, 'blocked' | 'stalled'>;
  readonly logger?: SagaLogger;
  readonly clock?: () => Date;
}
