import { sql } from 'drizzle-orm';
import {
  bigint,
  check,
  foreignKey,
  index,
  integer,
  jsonb,
  pgSchema,
  pgTable,
  primaryKey,
  text,
  timestamp,
  varchar,
} from 'drizzle-orm/pg-core';

import type { SagaTablesOptions } from '../types/saga-tables-options.type';
import { SAGA_CHECK_SQL } from './saga-check-sql';
import type { SagaInstanceColumns } from './saga-instance-columns.type';
import type { SagaJournalColumns } from './saga-journal-columns.type';
import { SAGA_LAST_MOVE_SQL } from './saga-last-move-sql';
import { sagaTableNamesOf } from './saga-table-names-of';
import type { SagaTables } from './saga-tables.type';

/**
 * The saga tables for the consumer drizzle schema, the same as `sagaTablesSql`:
 * instances and the step journal. The orchestrator does not need the schema (it writes raw
 * SQL), it is needed by drizzle-kit migrations and by reading from application code.
 *
 * The column maps are typed (`SagaInstanceColumns`, `SagaJournalColumns`), not inferred: an inferred type would be
 * printed into the published declarations with the builder types of the drizzle-orm line the package was built with.
 */
export const defineSagaTables = (options: SagaTablesOptions): SagaTables => {
  const n = sagaTableNamesOf(options);
  // An own schema: the drizzle tables are in the same one as the `sagaTablesSql` DDL.
  const table = (n.schema === undefined ? pgTable : pgSchema(n.schema).table) as typeof pgTable;
  const time = (name: string) => timestamp(name, { withTimezone: true, mode: 'date' });
  const instanceColumns: SagaInstanceColumns = {
    id: varchar('id', { length: 128 }).notNull(),
    name: varchar('name', { length: 64 }).notNull(),
    version: integer('version').notNull(),
    // An array of names is an instance of version 0.1.0; `{ names, stepKeyFormat, incarnation }` is the current one.
    steps: jsonb('steps')
      .$type<string[] | { names: string[]; stepKeyFormat: 2; incarnation: number }>()
      .notNull(),
    status: varchar('status', { length: 16 }).notNull(),
    stepIndex: integer('step_index').notNull(),
    attempt: integer('attempt').notNull(),
    generation: integer('generation').notNull().default(0),
    context: jsonb('context').$type<Record<string, unknown>>().notNull(),
    failure: text('failure'),
    lastError: text('last_error'),
    createdAt: time('created_at').notNull(),
    updatedAt: time('updated_at').notNull(),
    finishedAt: time('finished_at'),
    wakeAt: time('wake_at'),
  };
  const instances = table(n.instances, instanceColumns, (t) => [
    primaryKey({ name: n.instancesPkey, columns: [t.id] }),
    index(n.instancesStatusIdx).on(t.status, t.updatedAt),
    index(n.instancesCreatedIdx).on(t.createdAt),
    index(n.instancesMoveIdx).on(t.status, sql.raw(`(${SAGA_LAST_MOVE_SQL})`), t.id),
    check(n.instancesStateCheck, sql.raw(SAGA_CHECK_SQL.instancesState)),
  ]);
  const journalColumns: SagaJournalColumns = {
    // Without a name argument: the column is named by its key, "id" (the overload with a name differs between the
    // drizzle-orm lines only in the type, see SagaJournalColumns).
    id: bigint({ mode: 'bigint' }).generatedAlwaysAsIdentity().notNull(),
    sagaId: varchar('saga_id', { length: 128 }).notNull(),
    event: varchar('event', { length: 32 }).notNull(),
    phase: varchar('phase', { length: 16 }),
    stepIndex: integer('step_index'),
    step: varchar('step', { length: 64 }),
    attempt: integer('attempt'),
    generation: integer('generation').notNull(),
    detail: text('detail'),
    at: time('at').notNull(),
  };
  const journal = table(n.journal, journalColumns, (t) => [
    primaryKey({ name: n.journalPkey, columns: [t.id] }),
    foreignKey({ name: n.journalSagaFkey, columns: [t.sagaId], foreignColumns: [instances.id] }).onDelete(
      'cascade',
    ),
    index(n.journalSagaIdx).on(t.sagaId, t.id),
    check(n.journalPhaseCheck, sql.raw(SAGA_CHECK_SQL.journalPhase)),
  ]);
  return { instances, journal };
};
