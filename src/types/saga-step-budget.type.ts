/** The budget of a local step: the ceiling moment (`performance.now()`, ms) and the ceiling itself. */
export interface SagaStepBudget {
  readonly deadline: number;
  readonly limitMs: number;
}
