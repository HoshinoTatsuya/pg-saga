import { deepFreeze } from '../deep-freeze';

/**
 * The saga instance states. Active ones are `running` (steps are running) and
 * `compensating` (compensations are running); final ones are `completed`, `compensated`
 * (a step failed, the finished steps were compensated) and `resolved` (a stuck one
 * resolved by hand). `stuck`: a compensation exhausted its retries: the instance waits for
 * a human and does not move by itself. `blocked`: the delivery of the message the
 * instance waited for (a step command or a reply timer) went DEAD in the outbox: it will
 * never move by itself, it waits for a human (`SagaAdmin.retry` retries the step in the phase where it
 * stopped; `resolve`). It is set by `SagaStallWatch`.
 */
export const SAGA_STATUS = {
  running: 'running',
  compensating: 'compensating',
  completed: 'completed',
  compensated: 'compensated',
  stuck: 'stuck',
  resolved: 'resolved',
  blocked: 'blocked',
} as const;

deepFreeze(SAGA_STATUS);
