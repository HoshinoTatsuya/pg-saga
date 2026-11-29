/**
 * A consumer of the PUBLISHED declarations (scripts/check-public-types.sh): compiled against the emitted `.d.ts`
 * once with drizzle-orm 0.45 and once with 1.0, with `skipLibCheck: false`, so a declaration that names a drizzle
 * type of only one line fails here instead of silently turning into `any` for the other line's consumers.
 */
import { OutboxInbox, OutboxStore } from '@hoshinotatsuya/outbox';
import { defineSaga, defineSagaTables, SagaOrchestrator, sagaTablesSql } from '@hoshinotatsuya/pg-saga';
import { eq, sql } from 'drizzle-orm';
import { drizzle } from 'drizzle-orm/node-postgres';
import type { Pool } from 'pg';

type IsAny<T> = 0 extends 1 & T ? true : false;
type Equal<A, B> = (<T>() => T extends A ? 1 : 2) extends <T>() => T extends B ? 1 : 2 ? true : false;
type Expect<T extends true> = T;

const tables = defineSagaTables({ instances: 'saga_instances', journal: 'saga_journal' });
type Instance = typeof tables.instances.$inferSelect;
type Entry = typeof tables.journal.$inferSelect;

export type Checks = [
  Expect<Equal<IsAny<typeof defineSagaTables>, false>>,
  Expect<Equal<IsAny<typeof tables.instances>, false>>,
  Expect<Equal<IsAny<Instance>, false>>,
  Expect<Equal<Instance['id'], string>>,
  Expect<Equal<Instance['version'], number>>,
  Expect<Equal<Instance['generation'], number>>,
  Expect<Equal<Instance['context'], Record<string, unknown>>>,
  Expect<Equal<Instance['steps'], string[] | { names: string[]; stepKeyFormat: 2; incarnation: number }>>,
  Expect<Equal<Instance['createdAt'], Date>>,
  Expect<Equal<Instance['finishedAt'], Date | null>>,
  Expect<Equal<Instance['failure'], string | null>>,
  Expect<Equal<Entry['id'], bigint>>,
  Expect<Equal<Entry['at'], Date>>,
  Expect<Equal<Entry['phase'], string | null>>,
  Expect<Equal<IsAny<typeof SagaOrchestrator>, false>>,
];

const saga = defineSaga<{ orderId: string }>('order', { version: 1 })
  .step('reserve', {
    execute: async ({ tx, context }) => {
      const result = await tx.execute(sql`SELECT ${context.orderId}::text AS id`);
      return { rows: 'rows' in result ? result.rows.length : 0 };
    },
  })
  .build();

export const run = async (pool: Pool): Promise<unknown[]> => {
  const db = drizzle({ client: pool });
  const outbox = new OutboxStore(db, { table: 'app_outbox' });
  const orchestrator = new SagaOrchestrator({
    db,
    outbox,
    inbox: new OutboxInbox(db, { table: 'app_inbox' }),
    tables: { instances: 'saga_instances', journal: 'saga_journal' },
  }).register(saga);
  const started = await db.transaction((tx) => orchestrator.start(tx, saga, { id: 'order:1', input: { orderId: '1' } }));
  const rows = await db.select().from(tables.instances).where(eq(tables.instances.id, 'order:1'));
  return [started.started, rows, sagaTablesSql({ instances: 'saga_instances', journal: 'saga_journal' })];
};
