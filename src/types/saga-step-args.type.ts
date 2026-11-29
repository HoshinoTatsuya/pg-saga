import type { OutboxTransaction } from '@hoshinotatsuya/outbox';

/** What a local step (`execute`) and its compensation (`compensate`) receive. */
export interface SagaStepArgs<Ctx> {
  /**
   * The step transaction: the instance state, the journal and the
   * next command are written in it too. A step write through it is atomic with the saga progress;
   * a write past it (another connection, HTTP) is at least once.
   */
  readonly tx: OutboxTransaction;
  readonly context: Readonly<Ctx>;
  readonly sagaId: string;
  /**
   * The step idempotency key `<sagaId>#<incarnation>:<phase>:<step number>`:
   * the same in all attempts and generations of this instance, different for a new
   * instance with the same id: it is worth passing to an external system
   * (`Idempotency-Key`).
   */
  readonly stepKey: string;
  /**
   * The EXECUTION key of this step (in the execution phase it equals `stepKey`): the compensation
   * finds by it what to undo, even if the execution outcome is unknown and
   * nothing got into the context.
   */
  readonly executeStepKey: string;
  /** The attempt number, from 1. */
  readonly attempt: number;
  /** Aborted by the step `timeoutMs` and by the relay delivery ceiling. */
  readonly signal: AbortSignal;
}
