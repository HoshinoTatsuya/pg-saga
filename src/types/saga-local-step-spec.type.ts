import type { SagaContextMerge } from './saga-context-merge.type';
import type { SagaRetryOptions } from './saga-retry-options.type';
import type { SagaStepArgs } from './saga-step-args.type';
import type { SagaStepOutput } from './saga-step-output.type';

/**
 * A local step: executed by the saga executor in the transaction where the
 * instance state, the journal and the next command are written. If it threw, the transaction
 * rolled back entirely (the step effects too), and the failure is recorded separately:
 * a retry with a pause or compensations. `SagaStepRejectedError` means no retries.
 */
// biome-ignore lint/suspicious/noConfusingVoidType: a step without output is `async () => {}`, that is, Promise<void>
export interface SagaLocalStepSpec<Ctx, Out extends object | void> {
  execute(args: SagaStepArgs<Ctx>): Promise<Out>;
  /**
   * Undoing a finished step; without it the step is skipped during compensations.
   * The context is the one after the step (the output fields override the previous ones, as at runtime);
   * fields that later steps (already compensated) overwrote
   * arrive with their values: at the place of the step the type does not know them.
   */
  compensate?(args: SagaStepArgs<SagaContextMerge<Ctx, SagaStepOutput<Out>>>): Promise<void>;
  readonly retry?: SagaRetryOptions;
  readonly compensationRetry?: SagaRetryOptions;
  /** The ceiling of the step execution (and compensation) in ms: exceeding it is a failure with a retry. */
  readonly timeoutMs?: number;
}
