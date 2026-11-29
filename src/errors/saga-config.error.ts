/** A wrong saga definition, setting or argument, before touching the database. */
export class SagaConfigError extends Error {
  public override readonly name = 'SagaConfigError';

  public constructor(
    public readonly field: string,
    detail: string,
  ) {
    super(`pg-saga: ${field} — ${detail}`);
  }
}
