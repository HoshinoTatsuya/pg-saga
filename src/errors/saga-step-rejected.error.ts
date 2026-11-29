import { SAGA_STEP_REJECTED_MARK as REJECTED } from './saga-step-rejected-mark.constant';

/**
 * A final step refusal: throw it from `execute` to avoid spending retries
 * (a business refusal: "out of stock", "card declined"): compensations start
 * at once. From `compensate`: the instance goes to `stuck` at once.
 *
 * Recognized by a mark, not by `instanceof`: a step may throw it from another
 * copy of the package (a participant library on its own version), and `instanceof` is then
 * false: a final refusal would spend retries like an ordinary one.
 */
export class SagaStepRejectedError extends Error {
  public override readonly name = 'SagaStepRejectedError';

  public readonly [REJECTED] = true;

  /**
   * A final refusal from ANY copy of the package, and a wrapped one too: the transport or
   * the step code often wraps a failure (`new Error('…', { cause })`), and without
   * walking `cause` a final refusal would spend retries.
   */
  public static is(error: unknown): boolean {
    let current: unknown = error;
    for (let depth = 0; depth < 5 && typeof current === 'object' && current !== null; depth += 1) {
      if ((current as { [REJECTED]?: unknown })[REJECTED] === true) {
        return true;
      }
      current = (current as { cause?: unknown }).cause;
    }
    return false;
  }
}
