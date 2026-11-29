import type { integer, text, varchar } from 'drizzle-orm/pg-core';

import type { NotNullColumn } from './not-null-column.type';
import type { SagaJournalIdColumn } from './saga-journal-id-column.type';
import type { SagaTimeColumn } from './saga-time-column.type';

/** The columns of the saga journal table as the consumer's drizzle-orm types them (see `SagaInstanceColumns`). */
export type SagaJournalColumns = {
  id: SagaJournalIdColumn;
  sagaId: NotNullColumn<ReturnType<typeof varchar>>;
  event: NotNullColumn<ReturnType<typeof varchar>>;
  phase: ReturnType<typeof varchar>;
  stepIndex: ReturnType<typeof integer>;
  step: ReturnType<typeof varchar>;
  attempt: ReturnType<typeof integer>;
  generation: NotNullColumn<ReturnType<typeof integer>>;
  detail: ReturnType<typeof text>;
  at: NotNullColumn<SagaTimeColumn>;
};
