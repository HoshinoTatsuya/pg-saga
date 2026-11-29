import { deepFreeze } from '../deep-freeze';

/**
 * Defaults. A step retry is shorter and rarer than a compensation retry:
 * a step failure is cheap (the saga goes to compensations), and an exhausted compensation means
 * manual repair, so it gets more attempts and longer pauses. Times are in ms.
 */
export const SAGA_DEFAULTS = {
  /** Step retry: total attempts (the first + retries), the pause base and cap. */
  stepRetry: { maxAttempts: 3, backoffMs: 1_000, maxBackoffMs: 60_000 },
  /** Compensation retry before `stuck`. */
  compensationRetry: { maxAttempts: 5, backoffMs: 5_000, maxBackoffMs: 300_000 },
  /**
   * The ceiling of a local step without its own `timeoutMs`. Together with `lockTimeoutMs`
   * (waiting for the instance row) and `rollbackTimeoutMs` (ROLLBACK after a failure)
   * it must be LESS than the relay delivery ceiling (`outbox.config.deliveryTimeoutMs`,
   * 20 s by default in outbox: 12 + 5 + 2 = 19 s):
   * otherwise a slow step breaks the relay, the failure is not recorded, the delivery
   * is retried until DEAD, and the instance stays running forever. `register` checks this
   * against the settings of the orchestrator outbox store.
   */
  localStepTimeoutMs: 12_000,
  /** The ceiling of waiting for the instance row lock and other transaction locks. */
  lockTimeoutMs: 5_000,
  /**
   * The ROLLBACK ceiling of a saga transaction (`sagaTransactionRunner`). A rollback on a
   * healthy connection is instant: a step query does not run longer than the rest of the
   * step budget, and ROLLBACK does not wait behind it. If it takes longer, the connection is silent and
   * is destroyed. It is part of the delivery budget of a local step.
   */
  rollbackTimeoutMs: 2_000,
  /**
   * The idle ceiling of a transaction in `sagaTransactionRunner` without its own setting
   * (the admin, the CLI): the same as the default outbox relay delivery ceiling.
   * The orchestrator builds its transaction with the delivery ceiling of ITS OWN outbox.
   */
  idleInTransactionTimeoutMs: 20_000,
  /** Transaction retries on 40001/40P01 (pg-runtime). */
  transactionAttempts: 3,
  /** The inbox consumer for deduplicating saga messages. */
  consumer: 'saga',
  /** A longer failure text in `last_error`, `failure` and the journal is truncated. */
  errorMaxLength: 2_000,
} as const;

deepFreeze(SAGA_DEFAULTS);
