import type { SagaPhase } from './saga-phase.type';
import type { SagaStatus } from './saga-status.type';

/**
 * The metrics hook: instance transitions, called AFTER the transaction commits
 * (a transition that rolled back does not count). A hook failure is swallowed with
 * a warning: observation has no right to break the saga. "How many right now" snapshots
 * (active, stuck, the age of the oldest, started in a window) are `SagaAdmin.stats`.
 */
export interface SagaMetrics {
  completed?(event: { readonly saga: string; readonly sagaId: string; readonly durationMs: number }): void;
  /** The instance was compensated, once, including after a cancellation that had nothing to compensate. */
  compensated?(event: {
    readonly saga: string;
    readonly sagaId: string;
    readonly failure: string | null;
  }): void;
  stuck?(event: { readonly saga: string; readonly sagaId: string; readonly error: string | null }): void;
  stepFailed?(event: {
    readonly saga: string;
    readonly sagaId: string;
    readonly step: string;
    readonly phase: SagaPhase;
    readonly attempt: number;
    readonly willRetry: boolean;
    readonly error: string;
  }): void;
  /**
   * A step or its compensation is done. `sinceLastMoveMs` runs from the previous move of
   * the instance to completion: for a local step it is the delivery wait and the step
   * itself, for a remote one, from sending the command to the reply.
   */
  stepCompleted?(event: {
    readonly saga: string;
    readonly sagaId: string;
    readonly step: string;
    readonly phase: SagaPhase;
    readonly attempt: number;
    readonly sinceLastMoveMs: number;
  }): void;
  /**
   * A message of an instance whose definition version is not in the process (or it
   * diverged from the recorded one). A delivery failure because of the definition: ONE call per failed delivery
   * (relay retries too), that is, this is a failure counter, not a "happened" event.
   */
  /**
   * The instance stopped (`blocked`): the delivery of the message it waited for went
   * DEAD in the outbox (`SagaStallWatch`, after commit). Once per instance and
   * address: the next call only after a manual retry and a new DEAD.
   */
  blocked?(event: {
    readonly saga: string;
    readonly sagaId: string;
    readonly step: string;
    readonly phase: SagaPhase;
    readonly attempt: number;
    /** The id of the outbox message in DEAD and its type. */
    readonly messageId: string;
    readonly eventType: string;
    readonly error: string | null;
  }): void;
  /**
   * An active instance has not moved for longer than the `SagaStallWatch` threshold
   * (`stalledAfterMs`), and there is no DEAD of its message: a relay backlog, a long step,
   * a lost message. One call per episode (instance, address, the moment of the
   * last move) in the process; the watch does not retry the instance.
   */
  stalled?(event: {
    readonly saga: string;
    readonly sagaId: string;
    readonly status: SagaStatus;
    readonly step: string;
    readonly attempt: number;
    readonly stalledForMs: number;
  }): void;
  definitionUnavailable?(event: {
    readonly saga: string;
    readonly version: number;
    readonly reason: string;
  }): void;
}
