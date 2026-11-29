import { randomUUID } from 'node:crypto';

import { inboxTableSql, OUTBOX_TIMESTAMP, outboxTableSql } from '@hoshinotatsuya/outbox';
import { drizzle, type NodePgDatabase } from 'drizzle-orm/node-postgres';
import { Client, Pool } from 'pg';

import { sagaTablesSql } from '../schema/saga-tables-sql';
import { dropDatabase } from './drop-database';

/** The superuser address: `pnpm test` starts postgres:17 in docker. */
export const PG_TEST_URL = process.env.PG_TEST_URL;

/** Without an address the suite is skipped, and jest-assert-no-skipped fails the run. */
export const describeDb = PG_TEST_URL ? describe : describe.skip;

/** Table names of the test database. */
export const TEST_TABLES = {
  outbox: 'app_outbox',
  /** An outbox with time WITHOUT a zone (`OUTBOX_TIMESTAMP.naiveLocal`): the second table shape. */
  naiveOutbox: 'app_outbox_naive',
  inbox: 'app_inbox',
  instances: 'saga_instances',
  journal: 'saga_journal',
} as const;

/**
 * A separate suite database under the APPLICATION ROLE: without superuser rights, the owner of its
 * database: a superuser bypasses permissions, and a check under it would be green
 * for the wrong reason. `adminUrl` is the superuser of the same database: for
 * fixtures that need a foreign role (breaking someone else's connection).
 */
export interface TestDatabase {
  readonly url: string;
  readonly adminUrl: string;
  readonly role: string;
  readonly pool: Pool;
  readonly db: NodePgDatabase;
  /** One more pool of the same database: a "second replica" with its own connections. */
  newPool(max?: number): Pool;
  drop(): Promise<void>;
}

const DDL_BREAK = '--> statement-breakpoint';

export const createTestDatabase = async (): Promise<TestDatabase> => {
  const suffix = randomUUID().replaceAll('-', '');
  const name = `saga_${suffix}`;
  const role = `saga_app_${suffix}`;
  const admin = new Client({ connectionString: PG_TEST_URL });
  await admin.connect();
  await admin.query(
    `CREATE ROLE ${role} LOGIN PASSWORD 'app' NOSUPERUSER NOCREATEDB NOCREATEROLE NOBYPASSRLS`,
  );
  await admin.query(`CREATE DATABASE ${name} OWNER ${role}`);
  await admin.end();
  const adminUrl = new URL(PG_TEST_URL as string);
  adminUrl.pathname = `/${name}`;
  const url = new URL(adminUrl.toString());
  url.username = role;
  url.password = 'app';
  const pools: Pool[] = [];
  const newPool = (max = 10): Pool => {
    const pool = new Pool({ connectionString: url.toString(), max });
    // A connection broken by the server while idle does not crash the suite process.
    pool.on('error', () => undefined);
    pools.push(pool);
    return pool;
  };
  const pool = newPool();
  const { rows } = await pool.query<{ superuser: boolean }>(
    'SELECT rolsuper AS superuser FROM pg_roles WHERE rolname = current_user',
  );
  if (rows[0]?.superuser !== false) {
    throw new Error('the test role turned out to be a superuser: the permission checks would prove nothing');
  }
  return {
    url: url.toString(),
    adminUrl: adminUrl.toString(),
    role,
    pool,
    db: drizzle({ client: pool }),
    newPool,
    drop: async () => {
      await Promise.all(pools.map((item) => item.end().catch(() => undefined)));
      const cleanup = new Client({ connectionString: PG_TEST_URL });
      await cleanup.connect();
      await dropDatabase(cleanup, name);
      await cleanup.query(`DROP ROLE IF EXISTS ${role}`);
      await cleanup.end();
    },
  };
};

/** The outbox, inbox, saga and step effect tables: the libraries' DDL, as in a consumer migration. */
export const createSagaSchema = async (pool: Pool): Promise<void> => {
  for (const ddl of [
    outboxTableSql({
      name: TEST_TABLES.outbox,
      timestamps: OUTBOX_TIMESTAMP.zoned,
      // Ordering by aggregate: the specs also run the saga on an outbox with ordering: aggregate.
      indexNames: {
        aggregateOrder: `${TEST_TABLES.outbox}_aggregate_order`,
        fairness: `${TEST_TABLES.outbox}_fairness`,
      },
    }),
    outboxTableSql({
      name: TEST_TABLES.naiveOutbox,
      timestamps: OUTBOX_TIMESTAMP.naiveLocal,
      indexNames: { aggregateOrder: `${TEST_TABLES.naiveOutbox}_aggregate_order` },
    }),
    inboxTableSql({ name: TEST_TABLES.inbox, timestamps: OUTBOX_TIMESTAMP.zoned }),
    sagaTablesSql({ instances: TEST_TABLES.instances, journal: TEST_TABLES.journal }),
  ]) {
    await pool.query(ddl.replaceAll(DDL_BREAK, ''));
  }
  await pool.query(
    `CREATE TABLE effects (
       id serial PRIMARY KEY, saga_id text NOT NULL, step text NOT NULL, phase text NOT NULL, attempt int NOT NULL
     )`,
  );
};

/** Clean everything between checks. */
export const truncateSagaSchema = async (pool: Pool): Promise<void> => {
  await pool.query(
    `TRUNCATE ${TEST_TABLES.outbox}, ${TEST_TABLES.naiveOutbox}, ${TEST_TABLES.inbox}, ${TEST_TABLES.journal}, ${TEST_TABLES.instances}, effects`,
  );
};

/** A promise rejection → the rejection itself; a success is a check error. */
export const rejectionOf = async (work: Promise<unknown>): Promise<unknown> =>
  work.then(
    () => {
      throw new Error('a rejection was expected');
    },
    (error: unknown) => error,
  );

/**
 * Waits until `count` queries with `fragment` are waiting for a lock.
 * Polling the database, not a timer: the check continues when the race is ALREADY set up.
 */
export const waitForLockWaiters = async (pool: Pool, fragment: string, count: number): Promise<void> => {
  for (let attempt = 0; attempt < 400; attempt += 1) {
    const { rows } = await pool.query<{ n: number }>(
      `SELECT count(*)::int AS n FROM pg_stat_activity
        WHERE datname = current_database() AND wait_event_type = 'Lock' AND query ILIKE $1`,
      [`%${fragment}%`],
    );
    if (rows[0]?.n === count) {
      return;
    }
    await new Promise((resolve) => {
      setTimeout(resolve, 25);
    });
  }
  throw new Error(`${count} queries "${fragment}" did not start waiting for a lock`);
};
