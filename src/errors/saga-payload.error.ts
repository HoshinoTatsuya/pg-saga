/** A saga message (a command, a timer, a reply) or a step output of the wrong shape. */
export class SagaPayloadError extends Error {
  public override readonly name = 'SagaPayloadError';

  public constructor(detail: string) {
    super(`pg-saga: ${detail}`);
  }
}
