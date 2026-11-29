import { deepFreeze } from '../deep-freeze';

/**
 * The `aggregate_type` of saga messages in the outbox. With FIFO per aggregate (outbox
 * `ordering: aggregate`) an aggregate event is not sent until the previous one has been sent,
 * so the aggregate is chosen by whom the message is entitled to hold up:
 *
 * - `command` (the aggregate id is the instance id): immediate commands to the saga
 *   executor: their order is kept by the row lock and the address check, and they hold up
 *   only each other;
 * - `deferred` (the id is the message id): a deferred command (a retry pause): while
 *   not yet due, it would hold up everything queued after it;
 * - `timer` (the id is the message id): the reply timer of a remote step: the same;
 * - `reply` (the id is the message id): a participant reply as an outbox event;
 * - `remote`: the PREFIX of the aggregate of commands to participants by default:
 *   `saga-remote:<step number>`, the id is the instance id (`sagaRemoteAggregateType`).
 *   A participant may be down for a day, and its command on relay retries has no right to
 *   hold up either the commands of the saga itself or the commands to OTHER participants of the same
 *   instance. Among themselves the commands of one step go in order: a compensation
 *   does not overtake the execution.
 */
export const SAGA_AGGREGATE_TYPE = {
  command: 'saga',
  deferred: 'saga-deferred',
  timer: 'saga-timer',
  reply: 'saga-reply',
  remote: 'saga-remote',
} as const;

deepFreeze(SAGA_AGGREGATE_TYPE);
