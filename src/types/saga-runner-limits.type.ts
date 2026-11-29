/**
 * The ceilings that the `sagaTransactionRunner` runner applies to its
 * transaction, in ms. By them `register` computes the delivery budget of a local step:
 * a number from the orchestrator settings would drift from what the runner applies.
 */
export interface SagaRunnerLimits {
  /** `idle_in_transaction_session_timeout`: a step between its own queries is idle. */
  readonly idleInTransactionTimeoutMs: number;
  /** `lock_timeout`: waiting for the instance row and other locks. */
  readonly lockTimeoutMs: number;
  /** The ROLLBACK ceiling after a step failure (if longer, the connection is destroyed). */
  readonly rollbackTimeoutMs: number;
}
