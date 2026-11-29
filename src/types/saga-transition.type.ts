import type { SagaCommandDraft } from './saga-command-draft.type';
import type { SagaInstanceState } from './saga-instance-state.type';
import type { SagaJournalDraft } from './saga-journal-draft.type';
import type { SagaSignal } from './saga-signal.type';

/**
 * An instance transition: the new state, journal entries and the next command,
 * all written in ONE transaction together with the step effects; the metrics hooks run after
 * it commits.
 */
export interface SagaTransition {
  readonly state: SagaInstanceState;
  readonly journal: readonly SagaJournalDraft[];
  readonly command: SagaCommandDraft | null;
  readonly signals: readonly SagaSignal[];
}
