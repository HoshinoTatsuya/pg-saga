import { deepFreeze } from '../deep-freeze';

/** Instance journal events (the `event` column, varchar(32)). */
export const SAGA_JOURNAL_EVENT = {
  sagaStarted: 'saga-started',
  stepDispatched: 'step-dispatched',
  stepCompleted: 'step-completed',
  stepFailed: 'step-failed',
  stepTimedOut: 'step-timed-out',
  stepCompensated: 'step-compensated',
  compensationFailed: 'compensation-failed',
  sagaCompleted: 'saga-completed',
  sagaCompensated: 'saga-compensated',
  sagaStuck: 'saga-stuck',
  lateReply: 'late-reply',
  /** The step outcome is unknown and it has no compensation: an effect may have stayed with the participant. */
  uncompensatedUncertain: 'uncompensated-uncertain',
  manualRetry: 'manual-retry',
  manualResolve: 'manual-resolve',
  /** The saga was cancelled by the caller (`orchestrator.cancel`), compensations follow. */
  sagaCancelled: 'saga-cancelled',
  /** The message the instance waited for went DEAD in the outbox: the instance is `blocked`. */
  deliveryDead: 'delivery-dead',
} as const;

deepFreeze(SAGA_JOURNAL_EVENT);
