import { SAGA_LIMIT } from '../constants/saga-limit.constant';
import { SagaConfigError } from '../errors/saga-config.error';
import { sagaValueText } from '../runtime/saga-value-text';

/** An integer from `min` to int4: a setting that goes into a column or a timer. */
export const integer = (field: string, value: unknown, min: number): number => {
  if (typeof value !== 'number' || !Number.isInteger(value) || value < min || value > SAGA_LIMIT.int4Max) {
    throw new SagaConfigError(
      field,
      `an integer from ${min} to ${SAGA_LIMIT.int4Max}, got ${sagaValueText(value)}`,
    );
  }
  return value;
};
