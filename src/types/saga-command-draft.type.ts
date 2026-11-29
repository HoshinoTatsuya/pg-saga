import type { SagaPhase } from './saga-phase.type';

/** The next command to the saga executor (the `saga.command` event). */
export interface SagaCommandDraft {
  readonly phase: SagaPhase;
  readonly stepIndex: number;
  readonly attempt: number;
  readonly generation: number;
  /**
   * The pause before delivery in ms (a retry); `null` means at once. Relative: the due time
   * is computed by the orchestrator from ITS OWN clock, not from the transition mark.
   */
  readonly delayMs: number | null;
}
