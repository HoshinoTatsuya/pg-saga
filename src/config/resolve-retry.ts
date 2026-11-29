import type { SagaResolvedRetry } from '../types/saga-resolved-retry.type';
import type { SagaRetryOptions } from '../types/saga-retry-options.type';
import { integer } from './config-integer';

/** A retry with defaults filled in; the pause cap is no less than the base. */
export const resolveRetry = (
  field: string,
  options: SagaRetryOptions | undefined,
  defaults: SagaResolvedRetry,
): SagaResolvedRetry => {
  const maxAttempts = integer(`${field}.maxAttempts`, options?.maxAttempts ?? defaults.maxAttempts, 1);
  const backoffMs = integer(`${field}.backoffMs`, options?.backoffMs ?? defaults.backoffMs, 0);
  const maxBackoffMs = integer(
    `${field}.maxBackoffMs`,
    options?.maxBackoffMs ?? Math.max(defaults.maxBackoffMs, backoffMs),
    backoffMs,
  );
  return { maxAttempts, backoffMs, maxBackoffMs };
};
