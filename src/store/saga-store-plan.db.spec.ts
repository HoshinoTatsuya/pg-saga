import { type SQL, sql } from 'drizzle-orm';

import { SAGA_ACTIVE_STATUSES } from '../constants/saga-active-statuses.constant';
import { START } from '../testing/saga-rig';
import {
  createSagaSchema,
  createTestDatabase,
  describeDb,
  TEST_TABLES,
  type TestDatabase,
} from '../testing/saga-test-database';
import { sagaQuery } from './saga-query';
import { SagaStore } from './saga-store';

/** The plan nodes (EXPLAIN FORMAT JSON) in depth. */
const nodesOf = (plan: Record<string, unknown>): Array<Record<string, unknown>> => [
  plan,
  ...((plan.Plans as Array<Record<string, unknown>> | undefined) ?? []).flatMap(nodesOf),
];

/**
 * The stalled queries (`list` with `updatedBefore`, the watch pass `idleActive`)
 * filter and order by the last move, an expression the
 * `(status, updated_at)` index does not serve. On a volume with many finished ones the plan
 * must use the expression index, not read all active ones with a sort.
 */
describeDb('SagaStore: the plan of the stalled queries', () => {
  let database: TestDatabase;
  const store = new SagaStore({ instances: TEST_TABLES.instances, journal: TEST_TABLES.journal });

  beforeAll(async () => {
    database = await createTestDatabase();
    await createSagaSchema(database.pool);
    // Half are finished; there are many active ones, and almost all of them MOVE (the last
    // move is later than the threshold); every twentieth active one is stalled.
    await database.pool.query(
      `INSERT INTO ${TEST_TABLES.instances} (id, name, version, steps, status, step_index, attempt, context, created_at, updated_at, wake_at)
       SELECT 'i-' || g, 'order', 1, '["a"]', CASE WHEN g % 2 = 0 THEN 'completed' ELSE 'running' END, 0, 1, '{}',
              $1::timestamptz - make_interval(secs => g),
              CASE WHEN g % 40 = 1 THEN $1::timestamptz - make_interval(secs => g) ELSE $1::timestamptz + make_interval(secs => g) END,
              CASE WHEN g % 80 = 1 THEN $1::timestamptz + make_interval(secs => 10) END
         FROM generate_series(1, 40000) AS g`,
      [START],
    );
    await database.pool.query(`ANALYZE ${TEST_TABLES.instances}`);
  }, 60_000);

  afterAll(async () => {
    await database?.drop();
  });

  /** An executor that returns the plan of a store query instead of running it. */
  const explaining = () => {
    const plans: Array<Record<string, unknown>> = [];
    return {
      plans,
      db: {
        execute: async (query: SQL) => {
          const result = await sagaQuery(database.db, sql`EXPLAIN (FORMAT JSON) ${query}`);
          const [row] = result.rows as Array<{ 'QUERY PLAN': Array<{ Plan: Record<string, unknown> }> }>;
          plans.push(row?.['QUERY PLAN'][0]?.Plan ?? {});
          return { rows: [], rowCount: 0 };
        },
      },
    };
  };

  it.each([
    [
      'list({ statuses, updatedBefore })',
      (db: never) => store.list(db, { statuses: SAGA_ACTIVE_STATUSES, updatedBefore: START, limit: 100 }),
    ],
    ['idleActive (the watch)', (db: never) => store.idleActive(db, START, null, 100)],
    [
      'idleActive after the cursor',
      (db: never) =>
        store.idleActive(db, START, { at: new Date(START.getTime() - 10_000_000), id: 'i-1' }, 100),
    ],
  ] as const)('%s: the last move index', async (_name, run) => {
    const probe = explaining();
    await run(probe.db as never);
    const used = probe.plans
      .flatMap(nodesOf)
      .map((node) => node['Index Name'])
      .filter(Boolean);
    expect(used).toContain(`${TEST_TABLES.instances}_status_move_idx`);
  });
});
