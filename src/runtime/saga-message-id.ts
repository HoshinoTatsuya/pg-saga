import type { SagaMessageKey } from '../types/saga-message-key.type';
import { deterministicId } from './deterministic-id';
import { sagaMessageKeyText } from './saga-message-key-text';

/**
 * Saga message ids are deterministic from (instance, incarnation, generation,
 * phase, step, attempt): a command to the executor, a command to a remote participant, a reply timer
 * and a participant reply written to the same outbox. Different kinds have different ids and
 * different inbox keys.
 */
export const sagaMessageId = {
  command: (key: SagaMessageKey): string => deterministicId(sagaMessageKeyText('command', key)),
  remote: (key: SagaMessageKey): string => deterministicId(sagaMessageKeyText('remote', key)),
  timer: (key: SagaMessageKey): string => deterministicId(sagaMessageKeyText('timer', key)),
  reply: (commandId: string): string => deterministicId(`reply\u001f${commandId}`),
};
