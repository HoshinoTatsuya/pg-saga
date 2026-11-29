/**
 * A retry of a step or a compensation. The pause before attempt N+1 is
 * `min(maxBackoffMs, backoffMs × 2^(N-1))`, half of it random
 * (replicas that failed together do not retry in lockstep).
 */
export interface SagaRetryOptions {
  /** Total attempts, including the first; an integer ≥ 1. */
  readonly maxAttempts?: number;
  readonly backoffMs?: number;
  readonly maxBackoffMs?: number;
}
