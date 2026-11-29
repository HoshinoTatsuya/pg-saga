import type { SagaRunnerLimits } from '../types/saga-runner-limits.type';
import type { SagaTransactionRunner } from '../types/saga-transaction-runner.type';

/**
 * The ceilings of runners built by `sagaTransactionRunner`: `register` checks
 * local steps against what the runner REALLY applies (the row wait,
 * ROLLBACK, transaction idle time). An own wrapper (`deps.transaction`) does not get
 * here: its ceilings come from the orchestrator settings.
 */
export const sagaRunnerLimits = new WeakMap<SagaTransactionRunner, SagaRunnerLimits>();
