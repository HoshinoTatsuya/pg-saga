import type { SagaJournalEntry } from './saga-journal-entry.type';

/** A journal entry before insertion. */
export type SagaJournalDraft = Omit<SagaJournalEntry, 'id' | 'sagaId' | 'at'>;
