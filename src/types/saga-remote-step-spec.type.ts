import type { SagaRemoteArgs } from './saga-remote-args.type';
import type { SagaRemoteCommand } from './saga-remote-command.type';
import type { SagaRetryOptions } from './saga-retry-options.type';
import type { SagaUncertainMerge } from './saga-uncertain-merge.type';

/**
 * A remote step: a command to a participant through the outbox, the reply via `handleReply` (or
 * a reply event in the same outbox). The outcome on a timeout is unknown: the participant may have
 * done the step, but the reply did not arrive. So during compensations after a timeout
 * this step itself is compensated too: the participant compensation must tolerate
 * "nothing to undo", and its context is `SagaUncertainMerge`: the step output fields
 * may not have arrived (new ones are optional, overridden ones have the old OR the new type).
 *
 * The compensation gets the CURRENT instance context: fields that later
 * steps (themselves already compensated) overwrote arrive with their
 * values. The type does not see this: at the place of the step the later steps are not yet known.
 */
export interface SagaRemoteStepSpec<Ctx, Out extends object> {
  command(args: SagaRemoteArgs<Ctx>): SagaRemoteCommand;
  compensation?(args: SagaRemoteArgs<SagaUncertainMerge<Ctx, Out>>): SagaRemoteCommand;
  /** The reply timer (an event with `deliverAt`) in ms. Required: without it the step would wait for a reply forever. */
  readonly timeoutMs: number;
  readonly retry?: SagaRetryOptions;
  readonly compensationRetry?: SagaRetryOptions;
}
