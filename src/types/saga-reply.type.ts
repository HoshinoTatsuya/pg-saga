import type { SagaPhase } from './saga-phase.type';
import type { SagaReplyOutcome } from './saga-reply-outcome.type';

/**
 * A participant reply to a command. It is applied no more than once per command
 * (`commandId` is the inbox key): a second reply to the same command is a duplicate.
 */
export interface SagaReply {
  readonly commandId: string;
  readonly sagaId: string;
  readonly generation: number;
  readonly phase: SagaPhase;
  readonly stepIndex: number;
  readonly attempt: number;
  readonly outcome: SagaReplyOutcome;
  /**
   * The step output (an object: a literal, an interface, a class instance), merged into the
   * context. Only with `ok` of the execution phase.
   */
  readonly data?: object | null;
  /** The refusal reason (`failed`). */
  readonly error?: string;
  /** `false` means no retries (a final refusal). Retried by default. */
  readonly retryable?: boolean;
}
