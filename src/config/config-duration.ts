import { SAGA_LIMIT } from '../constants/saga-limit.constant';
import { SagaConfigError } from '../errors/saga-config.error';
import { sagaValueText } from '../runtime/saga-value-text';

/**
 * A duration in ms (an idle threshold, a snapshot window): an integer from 1 to
 * `SAGA_LIMIT.durationMaxMs`. It is not written to a column, so int4 (≈ 24.8 days)
 * is not its ceiling; the ceiling is shared by the API and the CLI.
 */
export const durationMs = (field: string, value: unknown): number => {
  if (
    typeof value !== 'number' ||
    !Number.isSafeInteger(value) ||
    value < 1 ||
    value > SAGA_LIMIT.durationMaxMs
  ) {
    throw new SagaConfigError(
      field,
      `an integer number of ms from 1 to ${SAGA_LIMIT.durationMaxMs}, got ${sagaValueText(value)}`,
    );
  }
  return value;
};
