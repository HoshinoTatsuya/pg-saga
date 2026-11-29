import type { pgTable } from 'drizzle-orm/pg-core';

import type { SagaInstanceColumns } from './saga-instance-columns.type';
import type { SagaJournalColumns } from './saga-journal-columns.type';

/**
 * The tables of `defineSagaTables`: the consumer's `pgTable` result for the saga columns, so one set of published
 * declarations serves drizzle-orm 0.45 and 1.0.
 */
export interface SagaTables {
  readonly instances: ReturnType<typeof pgTable<string, SagaInstanceColumns>>;
  readonly journal: ReturnType<typeof pgTable<string, SagaJournalColumns>>;
}
