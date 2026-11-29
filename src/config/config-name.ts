import { SAGA_LIMIT } from '../constants/saga-limit.constant';
import { SagaConfigError } from '../errors/saga-config.error';
import { sagaValueText } from '../runtime/saga-value-text';

/**
 * A saga or step name: a non-empty string of up to 64 characters without control characters and
 * without lone surrogates: names go into jsonb (`steps`) and text: jsonb
 * rejects a lone surrogate (22P02), and the driver silently replaces it with U+FFFD in text.
 */
export const sagaName = (field: string, value: unknown): string => {
  if (
    typeof value !== 'string' ||
    value.length === 0 ||
    value.length > SAGA_LIMIT.nameLength ||
    /\p{Cc}/u.test(value) ||
    !value.isWellFormed()
  ) {
    throw new SagaConfigError(
      field,
      `a non-empty string of up to ${SAGA_LIMIT.nameLength} characters without control characters and lone surrogates, got ${sagaValueText(value)}`,
    );
  }
  return value;
};
