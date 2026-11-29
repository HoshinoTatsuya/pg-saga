import type { SagaResolvedRetry } from '../types/saga-resolved-retry.type';

/**
 * The pause before attempt `attempt + 1`: `min(cap, base × 2^(attempt-1))`,
 * half constant, half random. Without the random part replicas
 * that failed on the same thing (the database is unavailable) would retry in lockstep.
 */
export const sagaBackoffMs = (retry: SagaResolvedRetry, attempt: number, random: () => number): number => {
  const full = Math.min(retry.maxBackoffMs, retry.backoffMs * 2 ** Math.max(0, attempt - 1));
  const half = full / 2;
  // A source that returned a non-number (NaN, Infinity) gives the middle: otherwise NaN in the
  // command due time (Invalid Date) and a write failure on every delivery until DEAD.
  const value = random();
  const share = Number.isFinite(value) ? Math.min(1, Math.max(0, value)) : 0.5;
  return Math.round(half + half * share);
};
