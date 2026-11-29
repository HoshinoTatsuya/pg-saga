import type { bigint } from 'drizzle-orm/pg-core';

import type { NotNullColumn } from './not-null-column.type';

/**
 * The identity column of the journal as the consumer's drizzle-orm types it: `bigint` in bigint mode (the
 * instantiation `bigint<'bigint'>` resolves on both lines), `GENERATED ALWAYS AS IDENTITY`, not null.
 */
export type SagaJournalIdColumn = NotNullColumn<
  ReturnType<ReturnType<typeof bigint<'bigint'>>['generatedAlwaysAsIdentity']>
>;
