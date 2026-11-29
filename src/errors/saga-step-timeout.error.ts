/** A local step did not fit in `timeoutMs`: the step transaction is rolled back, the failure is retried. */
export class SagaStepTimeoutError extends Error {
  public override readonly name = 'SagaStepTimeoutError';

  public constructor(public readonly timeoutMs: number) {
    super(`the step did not fit in ${timeoutMs} ms`);
  }
}
