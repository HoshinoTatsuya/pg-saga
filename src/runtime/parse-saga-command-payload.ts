import { SAGA_LIMIT } from '../constants/saga-limit.constant';
import { SAGA_PHASE } from '../constants/saga-phase.constant';
import { SagaPayloadError } from '../errors/saga-payload.error';
import type { SagaCommandPayload } from '../types/saga-command-payload.type';
import type { SagaPhase } from '../types/saga-phase.type';
import { payloadCount } from './payload-count';
import { sagaValueText } from './saga-value-text';

/**
 * Parsing the address of a saga message (a command, a timer, a reply): strictly, every
 * field. A message of the wrong shape is a delivery failure (the outbox retries it and puts it
 * into DEAD), not "skipped".
 */
export const parseSagaCommandPayload = (what: string, payload: unknown): SagaCommandPayload => {
  if (typeof payload !== 'object' || payload === null || Array.isArray(payload)) {
    throw new SagaPayloadError(`${what}: payload is not an object`);
  }
  const record = payload as Record<string, unknown>;
  const { sagaId, phase } = record;
  // The uuid case does not matter: a participant on a platform that formats GUIDs in upper case
  // returns the id that way. The inbox key is in lower case, as the orchestrator issued it.
  const commandId = typeof record.commandId === 'string' ? record.commandId.toLowerCase() : record.commandId;
  if (
    typeof commandId !== 'string' ||
    !/^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/.test(commandId)
  ) {
    throw new SagaPayloadError(`${what}: commandId is not a uuid: ${sagaValueText(record.commandId)}`);
  }
  if (typeof sagaId !== 'string' || sagaId.length === 0 || sagaId.length > SAGA_LIMIT.idLength) {
    throw new SagaPayloadError(`${what}: sagaId is not a string of up to ${SAGA_LIMIT.idLength} characters`);
  }
  if (!(Object.values(SAGA_PHASE) as unknown[]).includes(phase)) {
    throw new SagaPayloadError(`${what}: phase — ${sagaValueText(phase)}`);
  }
  return {
    commandId,
    sagaId,
    phase: phase as SagaPhase,
    generation: payloadCount(`${what}: generation`, record.generation, 0),
    stepIndex: payloadCount(`${what}: stepIndex`, record.stepIndex, 0),
    attempt: payloadCount(`${what}: attempt`, record.attempt, 1),
  };
};
