import { sql } from 'drizzle-orm';

import { SAGA_LIMIT } from '../constants/saga-limit.constant';
import { SagaPayloadError } from '../errors/saga-payload.error';
import { parseSagaCommandPayload } from '../runtime/parse-saga-command-payload';
import { sagaMessageId } from '../runtime/saga-message-id';
import type { SagaCommandMeta } from '../types/saga-command-meta.type';
import type { SagaDefinition } from '../types/saga-definition.type';
import type { SagaReplica } from './saga-rig';
import { TEST_TABLES } from './saga-test-database';

/**
 * Parsing a command on the participant side exactly as in version 0.1.0: the step key
 * must be `<sagaId>:<phase>:<number>` (format 1), the other fields of the service part
 * are not looked at. A mixed-fleet fixture: a participant not yet updated to
 * 0.2.0 receives commands of a 0.2.0 orchestrator.
 */
export const parseSagaCommandV010 = (
  payload: unknown,
): { readonly meta: SagaCommandMeta; readonly data: unknown } => {
  if (typeof payload !== 'object' || payload === null || !('sagaCommand' in payload)) {
    throw new SagaPayloadError('command to a participant: no sagaCommand');
  }
  const { sagaCommand, data } = payload as { sagaCommand: Record<string, unknown>; data: unknown };
  const address = parseSagaCommandPayload('command to a participant', sagaCommand);
  const { saga, step, version, stepKey } = sagaCommand;
  for (const [field, value] of [
    ['saga', saga],
    ['step', step],
  ] as const) {
    if (typeof value !== 'string' || value.length === 0 || value.length > SAGA_LIMIT.nameLength) {
      throw new SagaPayloadError(`command to a participant: ${field} is ${String(value)}`);
    }
  }
  if (typeof version !== 'number' || !Number.isInteger(version) || version < 1) {
    throw new SagaPayloadError(`command to a participant: version is ${String(version)}`);
  }
  if (stepKey !== `${address.sagaId}:${address.phase}:${address.stepIndex}`) {
    throw new SagaPayloadError(
      `command to a participant: stepKey does not match the address: ${String(stepKey)}`,
    );
  }
  return {
    meta: { ...address, saga: saga as string, step: step as string, version, stepKey },
    data,
  };
};

/**
 * An instance as version 0.1.0 starts it: `steps` is an array of names, the first
 * command has an id of its format (without an incarnation) in the instance aggregate.
 */
export const startAsV010 = async (
  replica: SagaReplica,
  definition: SagaDefinition<object, object>,
  id: string,
  input: object,
): Promise<void> => {
  const now = replica.clock.now;
  const commandId = sagaMessageId.command({
    sagaId: id,
    incarnation: null,
    generation: 0,
    phase: 'execute',
    stepIndex: 0,
    attempt: 1,
  });
  await replica.transaction(async (tx) => {
    await tx.execute(
      sql`INSERT INTO ${sql.identifier(TEST_TABLES.instances)}
            (id, name, version, steps, status, step_index, attempt, generation, context, created_at, updated_at)
          VALUES (${id}, ${definition.name}, ${definition.version},
                  ${JSON.stringify(definition.steps.map((step) => step.name))}::jsonb,
                  'running', 0, 1, 0, ${JSON.stringify(input)}::jsonb, ${now}, ${now})`,
    );
    await replica.outbox.enqueue(
      tx,
      [
        {
          id: commandId,
          aggregateType: 'saga',
          aggregateId: id,
          eventType: replica.orchestrator.eventTypes.command,
          payload: { commandId, sagaId: id, generation: 0, phase: 'execute', stepIndex: 0, attempt: 1 },
        },
      ],
      now,
    );
  });
};
