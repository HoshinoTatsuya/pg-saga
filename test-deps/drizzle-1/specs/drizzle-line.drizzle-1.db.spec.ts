import { readFileSync } from 'node:fs';
import { join } from 'node:path';

import { OUTBOX_TIMESTAMP, OutboxStore, outboxTableSql } from '@hoshinotatsuya/outbox';
import { sql } from 'drizzle-orm';
import { drizzle, NodePgTransaction } from 'drizzle-orm/node-postgres';
import { npmVersion } from 'drizzle-orm/version';

import { sagaTransactionRunner } from '../../../src/runtime/saga-transaction-runner';
import { DRIZZLE_LINE } from '../../../src/testing/drizzle-line';
import { createTestDatabase, describeDb, type TestDatabase } from '../../../src/testing/saga-test-database';

/**
 * The 1.0 run really loads drizzle-orm 1.0: the version of test-deps/drizzle-1, not the root
 * 0.45 (a mapping that silently fell back to the root copy would make the second run a repeat
 * of the first). The 0.45 counterpart is src/drizzle-line.drizzle-045.spec.ts.
 */
it('drizzle-orm of this run is the one test-deps/drizzle-1 declares', () => {
  const declared = JSON.parse(readFileSync(join(__dirname, '..', 'package.json'), 'utf8')) as {
    devDependencies: Record<string, string>;
  };
  expect(npmVersion).toBe(declared.devDependencies['drizzle-orm']);
  expect(DRIZZLE_LINE).toBe('1');
});

/**
 * The saga transaction is built by @hoshinotatsuya/pg-runtime and the outbox queries by
 * @hoshinotatsuya/outbox, both packages from node_modules with their own `drizzle-orm` imports: the
 * transaction handed to the work is a drizzle-orm 1.0 transaction (the class of THIS copy) over the given
 * pool, and the outbox store compiles this copy's `sql` (a second copy would not recognise its chunks).
 */
describeDb('the saga runtime on drizzle-orm 1.0 [PG_TEST_URL required]', () => {
  let database: TestDatabase;

  beforeAll(async () => {
    database = await createTestDatabase();
  });
  afterAll(async () => {
    await database?.drop();
  });

  it('the saga transaction is a drizzle-orm 1.0 transaction, and the outbox enqueues through it', async () => {
    const db = drizzle({ client: database.pool });
    expect(db.$client).toBe(database.pool);
    await database.pool.query(outboxTableSql({ name: 'line_outbox', timestamps: OUTBOX_TIMESTAMP.zoned }));
    const store = new OutboxStore(db, { table: 'line_outbox' });
    const run = sagaTransactionRunner(db);
    const seen = await run(async (tx) => {
      await store.enqueue(tx, [{ aggregateType: 'a', aggregateId: '1', eventType: 't', payload: { n: 1 } }]);
      const result = await tx.execute(sql`SELECT count(*)::int AS n FROM line_outbox`);
      return { isTransaction: tx instanceof NodePgTransaction, rows: 'rows' in result ? result.rows : [] };
    });
    expect(seen).toEqual({ isTransaction: true, rows: [{ n: 1 }] });
  });
});
