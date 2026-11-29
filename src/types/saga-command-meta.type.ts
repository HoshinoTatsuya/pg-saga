import type { SagaPhase } from './saga-phase.type';

/**
 * The service part of a command to a remote participant (`sagaCommand` in the payload):
 * everything needed to reply (`sagaReplyOf`) and not to execute the step twice
 * (`stepKey` is the same in all attempts).
 */
export interface SagaCommandMeta {
  readonly commandId: string;
  readonly sagaId: string;
  readonly saga: string;
  readonly version: number;
  readonly generation: number;
  readonly phase: SagaPhase;
  readonly stepIndex: number;
  readonly step: string;
  readonly attempt: number;
  readonly stepKey: string;
  /** The instance incarnation, for a format 2 key; absent for an instance of version 0.1.0 (format 1). */
  readonly incarnation?: number;
  /** The step execution key, in a compensation command (`meta.phase === 'compensate'`). */
  readonly executeStepKey?: string;
}
