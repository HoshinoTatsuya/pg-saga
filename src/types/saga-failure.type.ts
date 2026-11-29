/** A step failure in transition terms. */
export interface SagaFailure {
  readonly error: string;
  /** `false` means no retries (`SagaStepRejectedError`, `retryable: false` in a reply). */
  readonly retryable: boolean;
  /**
   * The step outcome is unknown (a remote step timeout: the participant may have done
   * it, but the reply did not arrive): during compensations the step itself is compensated too.
   */
  readonly uncertain: boolean;
  readonly timedOut: boolean;
}
