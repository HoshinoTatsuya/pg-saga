import { integer } from '../config/config-integer';
import { sagaName } from '../config/config-name';
import { SagaBuilder } from './saga-builder';

/**
 * Start a saga definition. `Input` is the input (the initial context), `version` is
 * the definition version: change it on any change to the set or order of steps,
 * otherwise in-flight instances get a "the definition diverged" refusal (that is better
 * than finishing on someone else's steps).
 *
 * ```ts
 * const order = defineSaga<{ orderId: string }>('order', { version: 1 })
 *   .step('reserve', { execute: async ({ tx, context }) => ({ reservationId: … }), compensate: … })
 *   .remoteStep<{ chargeId: string }>('charge', { command: ({ context }) => …, timeoutMs: 60_000 })
 *   .build();
 * ```
 */
export const defineSaga = <Input extends object>(
  name: string,
  options: { readonly version: number },
): SagaBuilder<Input, Input> =>
  new SagaBuilder<Input, Input>(sagaName('saga', name), integer('version', options?.version, 1), []);
