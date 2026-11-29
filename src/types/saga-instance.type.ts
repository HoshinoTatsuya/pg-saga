import type { SagaContext } from './saga-context.type';
import type { SagaStatus } from './saga-status.type';

/** A `saga_instances` row. */
export interface SagaInstance {
  readonly id: string;
  readonly name: string;
  readonly version: number;
  /** The step names of the definition the instance was started with. */
  readonly steps: readonly string[];
  readonly status: SagaStatus;
  /** The step being executed (`running`) or compensated (`compensating`, `stuck`). */
  readonly stepIndex: number;
  readonly attempt: number;
  /**
   * The incarnation is a random integer chosen at start: it is part of the message ids of the
   * instance and of the step key (`sagaStepKey`, format 2). A saga id can be taken
   * again after `prune`, and even with the same start moment (a frozen test
   * clock, a start `now` from the event time) the messages and keys of the new
   * instance will not coincide with the previous ones. `null` means the instance was started by version 0.1.0:
   * it lives out its life with its id and key format (`<sagaId>:<phase>:<number>`).
   */
  readonly incarnation: number | null;
  /** Grows on a manual retry: messages of the past generation are not applied. */
  readonly generation: number;
  readonly context: SagaContext;
  /** The failure the compensations started from. */
  readonly failure: string | null;
  readonly lastError: string | null;
  readonly createdAt: Date;
  readonly updatedAt: Date;
  readonly finishedAt: Date | null;
  /**
   * When the instance waits for the next message: the due time of a deferred command (a retry
   * pause) or of the reply timer of a remote step. Until it comes,
   * a motionless instance is not "stalled" but waiting.
   */
  readonly wakeAt: Date | null;
}
