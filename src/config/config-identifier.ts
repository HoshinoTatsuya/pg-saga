import { SAGA_LIMIT } from '../constants/saga-limit.constant';
import { SagaConfigError } from '../errors/saga-config.error';
import { sagaValueText } from '../runtime/saga-value-text';

/**
 * A Postgres object name: `[a-z_][a-z0-9_]*` and no longer than 63 bytes: a longer one
 * the server would silently truncate, and the derived index names would coincide.
 */
export const identifier = (field: string, value: unknown): string => {
  if (typeof value !== 'string' || !/^[a-z_][a-z0-9_]*$/.test(value)) {
    throw new SagaConfigError(field, `a name [a-z_][a-z0-9_]*, got ${sagaValueText(value)}`);
  }
  if (Buffer.byteLength(value) > SAGA_LIMIT.identifierBytes) {
    throw new SagaConfigError(field, `longer than ${SAGA_LIMIT.identifierBytes} bytes: ${value}`);
  }
  return value;
};
