import { OUTBOX_ORDERING, type OutboxDeliveryPort } from '@hoshinotatsuya/outbox';
import { drizzle } from 'drizzle-orm/node-postgres';
import type { Pool } from 'pg';

import { SAGA_STATUS } from '../constants/saga-status.constant';
import { defineSaga } from '../definition/define-saga';
import { parseSagaCommand } from '../remote/parse-saga-command';
import { createReplica, instanceOf, journalOf, START, type TestClock } from '../testing/saga-rig';
import {
  createSagaSchema,
  createTestDatabase,
  describeDb,
  TEST_TABLES,
  type TestDatabase,
  truncateSagaSchema,
} from '../testing/saga-test-database';
import { sagaAggregateAheadMs } from './saga-aggregate-ahead-ms';

const MINUTE = 60_000;

/**
 * The order of commands to a participant with clock skew (`sagaAggregateAheadMs`), on
 * BOTH outbox shapes: with time with a zone and without a zone (`naiveLocal`, the wall
 * time of the process zone). The session zone differs from the process zone: a difference
 * computed in the session zone would be off by the zone difference (hours), and a refund would overtake
 * a charge.
 */
describeDb.each([
  ['time with a zone', TEST_TABLES.outbox],
  ['time without a zone (naiveLocal)', TEST_TABLES.naiveOutbox],
])('outbox %s: the aggregate lead and the order of commands to a participant', (_label, outboxTable) => {
  let database: TestDatabase;
  let pool: Pool;
  let clock: TestClock;
  // The session zone is certainly not the process zone (the process zone cannot be changed in jest).
  const sessionZone = new Date(START).getTimezoneOffset() === 300 ? 'Asia/Tokyo' : 'America/New_York';

  beforeAll(async () => {
    database = await createTestDatabase();
    await createSagaSchema(database.pool);
    const { rows } = await database.pool.query<{ name: string }>('SELECT current_database() AS name');
    await database.pool.query(`ALTER DATABASE "${rows[0]?.name}" SET TimeZone = '${sessionZone}'`);
    // A new pool means new sessions: the database zone is applied on connect.
    pool = database.newPool();
  });

  afterAll(async () => {
    await database?.drop();
  });

  beforeEach(async () => {
    await truncateSagaSchema(pool);
    clock = { now: new Date(START) };
  });

  it('the process and session zones in the suite really differ (otherwise the check would prove nothing)', async () => {
    const { rows } = await pool.query<{ zone: string; offset: number }>(
      `SELECT current_setting('TimeZone') AS zone,
              (EXTRACT(EPOCH FROM ($1::timestamptz AT TIME ZONE 'UTC') - ($1::timestamptz AT TIME ZONE current_setting('TimeZone'))) / 60)::int AS offset`,
      [START],
    );
    // Behind a pooler the database zone does not reach already open server connections:
    // what matters is not it, but that the session zone is not the process zone.
    expect(rows[0]?.offset).not.toBe(new Date(START).getTimezoneOffset());
  });

  it('sagaAggregateAheadMs: a waiting event written 5 min later than our own clock: exactly 300000 ms', async () => {
    const replica = createReplica({ pool, clock, definitions: [], outboxTable });
    const ahead = new Date(START.getTime() + 5 * MINUTE);
    await replica.transaction((tx) =>
      replica.outbox.enqueue(
        tx,
        [{ aggregateType: 'billing', aggregateId: 'a-1', eventType: 'billing.charge', payload: {} }],
        ahead,
      ),
    );
    const db = drizzle({ client: pool });
    expect({
      ahead: await sagaAggregateAheadMs(
        db,
        { table: outboxTable, schema: null },
        { type: 'billing', id: 'a-1' },
        START,
      ),
      // The counterpart: a foreign aggregate: no waiting ones.
      other: await sagaAggregateAheadMs(
        db,
        { table: outboxTable, schema: null },
        { type: 'billing', id: 'a-2' },
        START,
      ),
    }).toEqual({ ahead: 5 * MINUTE, other: null });
    await replica.relay.stop({ deadlineMs: 1_000 });
  });

  it('a charge from a replica whose clock is 5 min ahead: a refund with a correct clock goes AFTER it', async () => {
    const definition = defineSaga<{ orderId: string }>('naive-skew', { version: 1 })
      .remoteStep('charge', {
        command: ({ stepKey }) => ({ eventType: 'billing.charge', payload: { stepKey } }),
        compensation: () => ({ eventType: 'billing.refund', payload: {} }),
        timeoutMs: 3_600_000,
        retry: { maxAttempts: 1 },
      })
      .build();
    const phases: string[] = [];
    let failures = 3;
    const port: OutboxDeliveryPort = async (delivery) => {
      const { meta } = parseSagaCommand(delivery.payload);
      if (meta.phase === 'execute' && failures > 0) {
        failures -= 1;
        throw new Error('the participant is down');
      }
      phases.push(meta.phase);
    };
    const participants = (): ReadonlyArray<readonly [string, OutboxDeliveryPort]> => [
      ['billing.charge', port],
      ['billing.refund', port],
    ];
    const fast = createReplica({
      pool,
      clock: { now: new Date(START.getTime() + 5 * MINUTE) },
      definitions: [definition],
      ordering: OUTBOX_ORDERING.aggregate,
      participants,
      outboxTable,
    });
    const slow = createReplica({
      pool,
      clock,
      definitions: [definition],
      ordering: OUTBOX_ORDERING.aggregate,
      participants,
      outboxTable,
    });
    await slow.start(definition, 'n-skew', { orderId: '1' });
    // The charge command is written by the replica with its clock ahead.
    await fast.relay.runOnce();
    expect(await journalOf(slow, 'n-skew')).toContain('step-dispatched:charge');
    await slow.transaction((tx) => slow.orchestrator.cancel(tx, 'n-skew', 'the customer changed their mind'));
    for (let step = 0; step < 40; step += 1) {
      for (let pass = 0; pass < 4; pass += 1) {
        await slow.relay.runOnce();
      }
      clock.now = new Date(clock.now.getTime() + 15_000);
    }
    const { rows } = await pool.query<{ event_type: string; ahead_ms: number }>(
      `SELECT event_type, (EXTRACT(EPOCH FROM (created_at - min(created_at) OVER ())) * 1000)::float8 AS ahead_ms
         FROM ${outboxTable} WHERE event_type IN ('billing.charge', 'billing.refund') ORDER BY created_at, id`,
    );
    // The refund is written strictly later than the charge (by 1 ms), although the replica's own clock was 5 min behind.
    expect(rows).toEqual([
      { event_type: 'billing.charge', ahead_ms: 0 },
      { event_type: 'billing.refund', ahead_ms: 1 },
    ]);
    expect({ phases, failures, status: (await instanceOf(slow, 'n-skew')).status }).toEqual({
      phases: ['execute', 'compensate'],
      failures: 0,
      status: SAGA_STATUS.compensating,
    });
    await fast.relay.stop({ deadlineMs: 1_000 });
    await slow.relay.stop({ deadlineMs: 1_000 });
  });
});
