/**
 * A failure of the step ITSELF (its function, the command builder, the output shape), not of the
 * infrastructure. Only it is recorded as a step failure (a retry or
 * compensations); a connection break, an unknown COMMIT outcome and other transaction
 * failures go out: the outbox retries the delivery, and the inbox does not let it
 * be applied twice.
 */
export class SagaStepFailure extends Error {
  public override readonly name = 'SagaStepFailure';

  public constructor(public readonly reason: unknown) {
    super('saga step failure', { cause: reason });
  }
}
