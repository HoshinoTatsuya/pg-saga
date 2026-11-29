import { deepFreeze } from '../deep-freeze';
import type { SagaContext } from '../types/saga-context.type';

/**
 * The context for a step is a frozen copy. A step changes the context only by its
 * output: changing a nested field in place (`context.items.push(x)`) would otherwise
 * get into the saved context past the step output (the transition writes
 * `{ ...context, ...output }` of the same object). The context is JSON, the copy is made through JSON.
 */
export const sagaFrozenContext = (context: SagaContext): SagaContext => {
  const copy = JSON.parse(JSON.stringify(context)) as SagaContext;
  deepFreeze(copy);
  return copy;
};
