import type { integer, jsonb, text, varchar } from 'drizzle-orm/pg-core';

import type { DefaultedColumn } from './defaulted-column.type';
import type { NotNullColumn } from './not-null-column.type';
import type { SagaTimeColumn } from './saga-time-column.type';

/**
 * A jsonb builder, only for the types below: `$type<T>()` is a generic method, and a type argument reaches it
 * only through an instantiation expression on a value. `declare`, so nothing exists at runtime.
 */
declare const jsonbBuilder: ReturnType<typeof jsonb>;

/**
 * The columns of the saga instances table as the consumer's drizzle-orm types them (0.45 or 1.0): every builder is
 * the result type of the drizzle function that makes it, `.notNull()`/`.default()` come from the builder's own
 * methods. `defineSagaTables` is typed from this, so its published declarations name no drizzle type of only one
 * line. Column names are `string` in the type; the database names live in the runtime table.
 *
 * A type alias, not an interface: drizzle's `pgTable` needs the column map to be a `Record`.
 */
export type SagaInstanceColumns = {
  id: NotNullColumn<ReturnType<typeof varchar>>;
  name: NotNullColumn<ReturnType<typeof varchar>>;
  version: NotNullColumn<ReturnType<typeof integer>>;
  // An array of names is an instance of version 0.1.0; `{ names, stepKeyFormat, incarnation }` is the current one.
  steps: NotNullColumn<
    ReturnType<
      typeof jsonbBuilder.$type<string[] | { names: string[]; stepKeyFormat: 2; incarnation: number }>
    >
  >;
  status: NotNullColumn<ReturnType<typeof varchar>>;
  stepIndex: NotNullColumn<ReturnType<typeof integer>>;
  attempt: NotNullColumn<ReturnType<typeof integer>>;
  generation: DefaultedColumn<NotNullColumn<ReturnType<typeof integer>>>;
  context: NotNullColumn<ReturnType<typeof jsonbBuilder.$type<Record<string, unknown>>>>;
  failure: ReturnType<typeof text>;
  lastError: ReturnType<typeof text>;
  createdAt: NotNullColumn<SagaTimeColumn>;
  updatedAt: NotNullColumn<SagaTimeColumn>;
  finishedAt: SagaTimeColumn;
  wakeAt: SagaTimeColumn;
};
