import type { SagaInstance } from '../types/saga-instance.type';

/**
 * The idempotency key of a step at the participant and in external systems. Format 2 is
 * `<sagaId>#<incarnation>:<phase>:<step number>`: a saga id can be taken again
 * after `prune`, and without the incarnation the participant would return by its key the OUTCOME
 * OF THE PREVIOUS saga (for example, "charged" for an already refunded payment). Format 1
 * (`<sagaId>:<phase>:<number>`) belongs to instances started by version 0.1.0: their key
 * does not change in the middle of their life, otherwise a step retry after a rollout would come to the
 * participant under a new key and be executed a second time.
 */
export const sagaStepKey = (
  instance: Pick<SagaInstance, 'id' | 'incarnation'>,
  phase: string,
  stepIndex: number,
): string =>
  instance.incarnation === null
    ? `${instance.id}:${phase}:${stepIndex}`
    : `${instance.id}#${instance.incarnation}:${phase}:${stepIndex}`;
