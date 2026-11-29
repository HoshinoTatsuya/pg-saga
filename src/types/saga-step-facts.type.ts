/**
 * What the instance journal knows about the step an UNEXPECTED reply came for:
 * whether the command of exactly this attempt and generation was sent (`dispatched`) and whether
 * the step is already done in this phase by any attempt (`done`: `step-completed` for
 * execution, `step-compensated` for compensation).
 */
export interface SagaStepFacts {
  readonly dispatched: boolean;
  readonly done: boolean;
}
