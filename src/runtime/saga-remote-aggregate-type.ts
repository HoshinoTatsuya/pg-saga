import { SAGA_AGGREGATE_TYPE } from '../constants/saga-aggregate-type.constant';
import type { SagaRemoteCommand } from '../types/saga-remote-command.type';

/**
 * The `aggregate_type` of a command to a remote participant (`aggregate_id` is the
 * instance id). The outbox FIFO per aggregate holds an event until the previous one
 * of the same aggregate has been sent, so the aggregate is the PAIR "participant, instance":
 *
 * - by default the participant is the step: `saga-remote:<step number>`. The execution and
 *   the compensation of a step go to one participant and go in order (a refund does not
 *   overtake a charge, a retry does not overtake the earlier attempt), and a command to a participant
 *   of one step that is down does not hold up a compensation at a live participant of another. Commands
 *   of different steps do not need ordering through the outbox: the next step goes only
 *   after the reply to the previous one, the compensation of a lower one after the compensation of an
 *   upper one. The execution event type does not fit for this: the compensation has its own;
 * - an own `aggregateType` of a command is a participant named by the caller: all commands
 *   of the instance with this type go in one queue. Different participants need different
 *   types, and the execution and compensation of one step need one.
 */
export const sagaRemoteAggregateType = (
  remote: Pick<SagaRemoteCommand, 'aggregateType'>,
  stepIndex: number,
): string => remote.aggregateType ?? `${SAGA_AGGREGATE_TYPE.remote}:${stepIndex}`;
