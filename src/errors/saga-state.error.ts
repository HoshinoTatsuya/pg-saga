import type { SagaStatus } from '../types/saga-status.type';

/** A manual action on an instance in the wrong state (retrying a non-`stuck` one and so on). */
export class SagaStateError extends Error {
  public override readonly name = 'SagaStateError';

  public constructor(
    public readonly sagaId: string,
    public readonly status: SagaStatus | null,
    action: string,
  ) {
    super(
      status === null
        ? `pg-saga: ${action}: no instance ${sagaId}`
        : `pg-saga: ${action}: instance ${sagaId} is in state ${status}, stuck or blocked is required (or stalled with an idle threshold)`,
    );
  }
}
