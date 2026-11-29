import type { SagaCommandPayload } from '../types/saga-command-payload.type';
import type { SagaInstance } from '../types/saga-instance.type';
import { sagaMessageId } from './saga-message-id';

/**
 * The message was issued by THIS incarnation of the instance: its id matches the
 * deterministic id from the message address and the instance incarnation. Checking
 * only the address fields let through messages of a previous incarnation with the same id
 * (after `prune` and a new start): a timer of the previous one failed a step of the new one by
 * timeout, and a delayed reply of the previous one merged foreign data into the new one.
 *
 * An instance of version 0.1.0 (no incarnation) issues and accepts ids of its format:
 * exactly the ones a 0.1.0 replica in a mixed fleet writes.
 */
export const sagaMessageBelongs = (
  kind: 'command' | 'remote' | 'timer',
  instance: Pick<SagaInstance, 'id' | 'incarnation'>,
  message: SagaCommandPayload,
): boolean =>
  message.sagaId === instance.id &&
  message.commandId ===
    sagaMessageId[kind]({
      sagaId: instance.id,
      incarnation: instance.incarnation,
      generation: message.generation,
      phase: message.phase,
      stepIndex: message.stepIndex,
      attempt: message.attempt,
    });
