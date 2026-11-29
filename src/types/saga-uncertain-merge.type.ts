import type { SagaKnownKeys } from './saga-known-keys.type';

/**
 * The context after a step whose outcome is UNKNOWN (a compensation of a remote step after
 * a timeout): the output may or may not have arrived. Fields only from the output are
 * optional; fields the output overrides have the old OR the new type;
 * the others are as they were. The intersection `Ctx & Partial<Out>` collapsed to `never`
 * a field whose type the step changes (`status: 'new'` → `'charged'`). Distributive
 * over the variants, like `SagaContextMerge`; dictionary fields (an index signature of
 * the output) are not added: the output may not have arrived.
 */
export type SagaUncertainMerge<Ctx, Out> = Ctx extends unknown
  ? Out extends unknown
    ? Omit<Ctx, SagaKnownKeys<Out>> & {
        [K in Exclude<SagaKnownKeys<Out>, keyof Ctx>]?: Out[K];
      } & {
        [K in Extract<SagaKnownKeys<Out>, keyof Ctx>]: Ctx[K] | Out[K];
      }
    : never
  : never;
