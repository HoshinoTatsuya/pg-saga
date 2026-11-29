/** A retry after filling in the defaults. */
export interface SagaResolvedRetry {
  readonly maxAttempts: number;
  readonly backoffMs: number;
  readonly maxBackoffMs: number;
}
