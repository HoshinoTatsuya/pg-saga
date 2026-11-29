import type { SagaKnownKeys } from './saga-known-keys.type';

/**
 * The context after a step: the fields of the step output OVERRIDE the previous ones with the same name, the
 * same way as `{ ...context, ...output }` at runtime. The intersection `Ctx & Out`
 * collapsed the context to `never` if a step changed a field type (`status: 'new'` →
 * `'paid'`), and the next step did not compile.
 *
 * Distributive over the input and output variants: `Omit` over a union keeps
 * only the common fields, and a union input (`{ kind: 'retail'; sku } | { kind:
 * 'b2b'; contractId }`) would lose the variant fields after the very first step.
 * Only the EXPLICIT keys of the output override: a dictionary output (`Record<string, X>`)
 * does not erase the previous fields in the type: their values are in place at runtime as long as
 * the dictionary does not contain the same key.
 */
export type SagaContextMerge<Ctx, Out> = Ctx extends unknown
  ? Out extends unknown
    ? Omit<Ctx, SagaKnownKeys<Out>> & Out
    : never
  : never;
