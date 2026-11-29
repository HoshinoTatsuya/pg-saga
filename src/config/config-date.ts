import { SagaConfigError } from '../errors/saga-config.error';
import { sagaValueText } from '../runtime/saga-value-text';

/**
 * A moment from the caller (`now` of a start, `at` of a cancellation, the prune cutoff, the snapshot
 * threshold): a Date by tag, not by `instanceof` (a Date from another realm is also
 * accepted), and not an Invalid Date: otherwise a server refusal 22007 in the middle of
 * the caller's transaction or a query by `NaN`.
 */
export const sagaDate = (field: string, value: unknown): Date => {
  if (Object.prototype.toString.call(value) !== '[object Date]' || Number.isNaN((value as Date).getTime())) {
    throw new SagaConfigError(field, `a moment (Date), got ${sagaValueText(value)}`);
  }
  return new Date((value as Date).getTime());
};
