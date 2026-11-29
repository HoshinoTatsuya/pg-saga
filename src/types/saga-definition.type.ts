import type { SagaContext } from './saga-context.type';
import type { SagaStep } from './saga-step.type';

/**
 * A saga definition (`defineSaga(...).step(...).build()`): the name, the version and the steps
 * in order. An instance stores the version and step names it was started with and
 * finishes by them: a definition of another version does not apply to it.
 */
export interface SagaDefinition<Input extends object = SagaContext, Ctx extends object = SagaContext> {
  readonly name: string;
  readonly version: number;
  readonly steps: readonly SagaStep[];
  /** Only for type inference: there is no value. */
  readonly types?: { readonly input: Input; readonly context: Ctx };
}
