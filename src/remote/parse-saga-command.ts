import { SAGA_LIMIT } from '../constants/saga-limit.constant';
import { SagaPayloadError } from '../errors/saga-payload.error';
import { parseSagaCommandPayload } from '../runtime/parse-saga-command-payload';
import { sagaValueText } from '../runtime/saga-value-text';
import type { SagaCommandMeta } from '../types/saga-command-meta.type';

/**
 * Parsing a remote step command on the participant side: the service part
 * (`meta`, for the reply and for idempotency by `meta.stepKey`) and the data
 * that the step `command` built.
 */
export const parseSagaCommand = (
  payload: unknown,
): { readonly meta: SagaCommandMeta; readonly data: unknown } => {
  if (typeof payload !== 'object' || payload === null || !('sagaCommand' in payload)) {
    throw new SagaPayloadError('command to a participant: no sagaCommand');
  }
  const { sagaCommand, data } = payload as { sagaCommand: Record<string, unknown>; data: unknown };
  const address = parseSagaCommandPayload('command to a participant', sagaCommand);
  const { saga, step, version, stepKey, incarnation, executeStepKey } = sagaCommand;
  for (const [field, value] of [
    ['saga', saga],
    ['step', step],
  ] as const) {
    if (typeof value !== 'string' || value.length === 0 || value.length > SAGA_LIMIT.nameLength) {
      throw new SagaPayloadError(`command to a participant: ${field} is ${sagaValueText(value)}`);
    }
  }
  if (
    typeof version !== 'number' ||
    !Number.isInteger(version) ||
    version < 1 ||
    version > SAGA_LIMIT.int4Max
  ) {
    throw new SagaPayloadError(`command to a participant: version is ${sagaValueText(version)}`);
  }
  if (
    incarnation !== undefined &&
    (typeof incarnation !== 'number' || !Number.isSafeInteger(incarnation) || incarnation < 0)
  ) {
    throw new SagaPayloadError(`command to a participant: incarnation is ${sagaValueText(incarnation)}`);
  }
  // A format 2 key includes the incarnation (a saga id can be taken again after prune),
  // format 1 is an instance of an earlier package version.
  const keyOf = (phase: string): string =>
    incarnation === undefined
      ? `${address.sagaId}:${phase}:${address.stepIndex}`
      : `${address.sagaId}#${incarnation}:${phase}:${address.stepIndex}`;
  if (stepKey !== keyOf(address.phase)) {
    throw new SagaPayloadError(
      `command to a participant: stepKey does not match the address: ${sagaValueText(stepKey)}`,
    );
  }
  if (executeStepKey !== undefined && executeStepKey !== keyOf('execute')) {
    throw new SagaPayloadError(
      `command to a participant: executeStepKey does not match the address: ${sagaValueText(executeStepKey)}`,
    );
  }
  return {
    meta: {
      ...address,
      saga: saga as string,
      step: step as string,
      version,
      stepKey,
      ...(incarnation === undefined ? {} : { incarnation }),
      ...(executeStepKey === undefined ? {} : { executeStepKey }),
    },
    data,
  };
};
