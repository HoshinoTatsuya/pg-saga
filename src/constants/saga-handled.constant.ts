import { deepFreeze } from '../deep-freeze';

/**
 * The outcome of handling one saga message:
 * - `applied`: a step (or a compensation) was executed or a reply applied, the saga moved;
 * - `failure-recorded`: a step failed: a retry was recorded or compensations started;
 * - `dispatched`: a command to a remote participant was written to the outbox;
 * - `duplicate`: the message was already handled (inbox): a redelivery;
 * - `stale`: the instance waits for something else (the step moved, the attempt changed,
 *   the saga finished): the message changes nothing.
 */
export const SAGA_HANDLED = {
  applied: 'applied',
  failureRecorded: 'failure-recorded',
  dispatched: 'dispatched',
  duplicate: 'duplicate',
  stale: 'stale',
} as const;

deepFreeze(SAGA_HANDLED);
