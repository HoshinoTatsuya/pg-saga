/** The result of a watch pass (`SagaStallWatch.runOnce`). */
export interface SagaStallWatchReport {
  /** How many motionless active ones were checked for the DEAD of the expected message. */
  readonly checked: number;
  /** The ids of instances moved to `blocked` by this pass. */
  readonly blocked: readonly string[];
  /** The ids of instances with a NEW `stalled` episode (the hook was called by this pass). */
  readonly stalled: readonly string[];
}
