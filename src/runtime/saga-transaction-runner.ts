import type { OutboxTransaction } from '@hoshinotatsuya/outbox';
import { type PoolDatabase, transactionKeepingFailure } from '@hoshinotatsuya/pg-runtime';

import { integer } from '../config/config-integer';
import { SAGA_DEFAULTS } from '../constants/saga-defaults.constant';
import { SagaConfigError } from '../errors/saga-config.error';
import type { SagaTransactionRunner } from '../types/saga-transaction-runner.type';
import { sagaRunnerLimits } from './saga-runner-limits';

/**
 * The saga transaction is `transactionKeepingFailure` from `@hoshinotatsuya/pg-runtime`:
 * the connection does not leak and does not go back to the pool broken, a break after COMMIT is
 * `CommitOutcomeUnknownError` (the outbox retries the delivery, the inbox decides whether it happened),
 * the whole work is retried on 40001/40P01, there is a ceiling on waiting for locks.
 *
 * And the transaction IDLE ceiling (`idle_in_transaction_session_timeout`):
 * a client that lost the network in the middle of a step (a frozen route, a node pause)
 * releases the connection by its own timeouts, but the server does not see this: the session
 * stays "idle in transaction" with the instance row lock and the inbox key
 * until the network thaws or the server TCP keepalive fires (hours). The cancellation and the
 * deliveries of the instance fail on waiting for the lock all this time.
 * The ceiling must exceed the longest idle time of a LEGITIMATE step (a step between
 * its own queries waits for an external call): the orchestrator takes the relay delivery
 * ceiling (`deliveryTimeoutMs`), which is larger than any local step.
 *
 * The runner registers its ceilings (`lockTimeoutMs`, `rollbackTimeoutMs`, idle)
 * for itself: the orchestrator `register` computes the delivery budget from
 * them, not from its own settings, which do not reach this runner.
 */
export const sagaTransactionRunner = (
  db: unknown,
  options: {
    readonly lockTimeoutMs?: number;
    readonly attempts?: number;
    readonly idleInTransactionTimeoutMs?: number;
    /** The ROLLBACK ceiling in ms; `SAGA_DEFAULTS.rollbackTimeoutMs` by default. */
    readonly rollbackTimeoutMs?: number;
  } = {},
): SagaTransactionRunner => {
  if (typeof (db as { $client?: unknown } | null)?.$client !== 'object') {
    throw new SagaConfigError(
      'db',
      'the saga own transaction needs a pg pool (drizzle({ client: pool })); otherwise pass deps.transaction',
    );
  }
  const lockTimeoutMs = integer('lockTimeoutMs', options.lockTimeoutMs ?? SAGA_DEFAULTS.lockTimeoutMs, 1);
  const attempts = integer('attempts', options.attempts ?? SAGA_DEFAULTS.transactionAttempts, 1);
  const rollbackTimeoutMs = integer(
    'rollbackTimeoutMs',
    options.rollbackTimeoutMs ?? SAGA_DEFAULTS.rollbackTimeoutMs,
    1,
  );
  const idleInTransactionTimeoutMs = integer(
    'idleInTransactionTimeoutMs',
    options.idleInTransactionTimeoutMs ?? SAGA_DEFAULTS.idleInTransactionTimeoutMs,
    1,
  );
  const runner: SagaTransactionRunner = <T>(work: (tx: OutboxTransaction) => Promise<T>): Promise<T> =>
    transactionKeepingFailure<T, PoolDatabase, OutboxTransaction>(db as PoolDatabase, (tx) => work(tx), {
      lockTimeoutMs,
      idleInTransactionTimeoutMs,
      rollbackTimeoutMs,
      retry: { attempts, backoffMs: 50 },
    });
  sagaRunnerLimits.set(runner, { idleInTransactionTimeoutMs, lockTimeoutMs, rollbackTimeoutMs });
  return runner;
};
