import type { NewOutboxMessage } from '@hoshinotatsuya/outbox';

import { SAGA_AGGREGATE_TYPE } from '../constants/saga-aggregate-type.constant';
import { SAGA_EVENT_TYPE } from '../constants/saga-event-type.constant';
import { sagaMessageId } from '../runtime/saga-message-id';
import type { SagaReply } from '../types/saga-reply.type';

/**
 * A reply as an outbox event, for a participant in the same database: write it in the
 * participant transaction together with the step effect, and the orchestrator gets it through the same
 * relay. The id is deterministic from the command: a reply written again is not
 * duplicated.
 */
export const sagaReplyMessage = (
  reply: SagaReply,
  eventType: string = SAGA_EVENT_TYPE.reply,
): NewOutboxMessage => ({
  id: sagaMessageId.reply(reply.commandId),
  // Every reply has its own aggregate: with FIFO per aggregate (outbox `ordering:
  // aggregate`) a reply in the instance aggregate would wait behind a deferred retry
  // command: the success of an earlier attempt would be applied only after the retry pause
  // (minutes for a compensation), and the participant would get an extra command.
  aggregateType: SAGA_AGGREGATE_TYPE.reply,
  aggregateId: sagaMessageId.reply(reply.commandId),
  eventType,
  payload: reply,
});
