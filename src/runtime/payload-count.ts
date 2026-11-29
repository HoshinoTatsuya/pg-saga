import { SAGA_LIMIT } from '../constants/saga-limit.constant';
import { SagaPayloadError } from '../errors/saga-payload.error';
import { sagaValueText } from './saga-value-text';

/** An integer field of a saga message from `min` to int4; otherwise a parse failure. */
export const payloadCount = (what: string, value: unknown, min: number): number => {
  if (typeof value !== 'number' || !Number.isInteger(value) || value < min || value > SAGA_LIMIT.int4Max) {
    throw new SagaPayloadError(`${what}: ${sagaValueText(value)} is not an integer ≥ ${min}`);
  }
  return value;
};
