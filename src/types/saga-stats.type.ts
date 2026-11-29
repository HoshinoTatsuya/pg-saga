/** A snapshot of one saga (`SagaAdmin.stats`). */
export interface SagaStats {
  readonly saga: string;
  readonly running: number;
  readonly compensating: number;
  readonly stuck: number;
  /** Stopped on a DEAD of the expected message (`SagaStallWatch`) and waiting for a human. */
  readonly blocked: number;
  /** Started since the `since` moment. */
  readonly started: number;
  /** Finished successfully since `since`. */
  readonly completed: number;
  /** Finished by compensations since `since`. */
  readonly compensated: number;
  /** Resolved by hand (`resolve`) since `since`: otherwise they disappeared from the snapshot after `stuck`. */
  readonly resolved: number;
  /** The age of the oldest active (`running`/`compensating`) instance; `null` if there are no active ones. */
  readonly oldestActiveAgeMs: number | null;
  /**
   * The running/compensating one that has not moved for the longest time (by `updated_at`): the
   * "saga is stalled" signal: the delivery went DEAD, and the instance does not know about it.
   * `oldestActiveAgeMs` (by `created_at`) does not tell a long saga from a stalled one.
   */
  readonly longestIdleActiveMs: number | null;
}
