/**
 * The definition the instance was started with is not in this process: the version is not
 * registered (a rollout: an instance of a new version came to an old replica)
 * or the registered version diverged from the one recorded in the instance (steps were
 * renamed or reordered without changing the version). The instance is not touched,
 * the delivery fails, and the outbox retries it on a replica with the right version.
 */
export class SagaDefinitionUnavailableError extends Error {
  public override readonly name = 'SagaDefinitionUnavailableError';

  public constructor(
    public readonly saga: string,
    public readonly version: number,
    public readonly reason: string,
  ) {
    super(`pg-saga: saga ${saga} version ${version}: ${reason}`);
  }
}
