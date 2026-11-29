import { SAGA_JOURNAL_EVENT } from '../constants/saga-journal-event.constant';
import { SAGA_PHASE } from '../constants/saga-phase.constant';
import { SAGA_STATUS } from '../constants/saga-status.constant';
import type { SagaInstance } from '../types/saga-instance.type';
import type { SagaJournalDraft } from '../types/saga-journal-draft.type';
import type { SagaReply } from '../types/saga-reply.type';
import type { SagaStepFacts } from '../types/saga-step-facts.type';

/**
 * A `late-reply` entry for a SUCCESS the instance no longer waits for, or `null`.
 *
 * A late success is an event when the participant has the effect but the saga did not account for it:
 * the command of this attempt and generation really was sent (`dispatched`), and the step
 * in this phase was not done by ANY attempt (`done` is false). Then it is a success of the
 * step after the rollback began (the compensation could have reached the participant earlier),
 * a compensation success of a stuck one (a manual refund would be the second one) or a success of a
 * generation before a manual retry. Otherwise it is not an event: a duplicate of a step already
 * passed by another attempt or generation, of a running, rolled-back or
 * finished saga (the participant returned the same outcome by `stepKey`), and a reply to a
 * command that never existed (a compensation of a running or finished saga).
 *
 * A message of another incarnation does not get here: the id check cuts it off.
 */
export const sagaLateReply = (
  instance: SagaInstance,
  reply: SagaReply,
  facts: SagaStepFacts,
): SagaJournalDraft | null => {
  if (!facts.dispatched || facts.done) {
    return null;
  }
  const rolledBack = (
    [SAGA_STATUS.compensating, SAGA_STATUS.compensated, SAGA_STATUS.stuck] as string[]
  ).includes(instance.status);
  return {
    event: SAGA_JOURNAL_EVENT.lateReply,
    phase: reply.phase,
    stepIndex: reply.stepIndex,
    step: instance.steps[reply.stepIndex] ?? null,
    attempt: reply.attempt,
    generation: reply.generation,
    detail:
      reply.phase === SAGA_PHASE.compensate
        ? `the compensation was done by the participant after it was no longer awaited; instance state: ${instance.status}`
        : rolledBack
          ? `step success after the rollback began; instance state: ${instance.status}`
          : instance.status === SAGA_STATUS.resolved
            ? // Resolved by hand, from a rollback (stuck) or stalled (running): "after the rollback" is wrong for the second.
              'step success after the instance was resolved by hand (resolved): the participant has the effect but the saga did not account for it'
            : reply.generation < instance.generation
              ? `success of generation ${reply.generation} after a manual retry (generation ${instance.generation})`
              : `success of attempt ${reply.attempt}, which the instance does not wait for; instance state: ${instance.status}`,
  };
};
