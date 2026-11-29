import { setTimeout as delay } from 'node:timers/promises';

import { pgExecutor, withPgTransaction } from '@hoshinotatsuya/outbox/pg';
import { Pool } from 'pg';
import { runSagaStuckCli } from '../cli/run-saga-stuck-cli';
import type { SagaStuckCliIo } from '../cli/saga-stuck-cli-io.type';
import { SAGA_STATUS } from '../constants/saga-status.constant';
import { SagaConfigError } from '../errors/saga-config.error';
import { SagaStateError } from '../errors/saga-state.error';
import {
  createReplica,
  effectsOf,
  instanceOf,
  pump,
  type SagaReplica,
  START,
  type TestClock,
} from '../testing/saga-rig';
import {
  createSagaSchema,
  createTestDatabase,
  describeDb,
  TEST_TABLES,
  type TestDatabase,
  truncateSagaSchema,
} from '../testing/saga-test-database';
import { type FailureScript, newScript, orderSaga } from '../testing/test-sagas';
import { SagaAdmin } from './saga-admin';

const MINUTE = 60_000;

/** Snapshots for metrics, the stuck report and the manual repair CLI, on a real database. */
describeDb('SagaAdmin and the saga-stuck CLI', () => {
  let database: TestDatabase;
  let clock: TestClock;
  let script: FailureScript;
  let replica: SagaReplica;
  let definition: ReturnType<typeof orderSaga>;

  beforeAll(async () => {
    database = await createTestDatabase();
    await createSagaSchema(database.pool);
  });

  afterAll(async () => {
    await database?.drop();
  });

  beforeEach(async () => {
    await truncateSagaSchema(database.pool);
    clock = { now: new Date(START) };
    script = newScript();
    definition = orderSaga(script);
    replica = createReplica({ pool: database.pool, clock, definitions: [definition] });
  });

  /** A stuck instance: charge refused finally, the reserve compensation always fails. */
  const stuck = async (id: string): Promise<void> => {
    script.execute.set('charge', 'reject');
    script.compensate.set('reserve', 'always');
    await replica.start(definition, id, { orderId: id });
    await pump(clock, [replica]);
    script.execute.clear();
    script.compensate.clear();
  };

  it('stats: active, stuck, started and finished since a moment, the age of the oldest active one', async () => {
    await replica.start(definition, 'old-done', { orderId: '0' });
    await pump(clock, [replica]);
    clock.now = new Date(START.getTime() + 10 * MINUTE);
    const since = clock.now;
    await stuck('st-1');
    await replica.start(definition, 'done-1', { orderId: '1' });
    await pump(clock, [replica]);
    script.execute.set('reserve', 'reject');
    await replica.start(definition, 'comp-1', { orderId: '2' });
    await pump(clock, [replica]);
    script.execute.clear();
    await replica.start(definition, 'run-1', { orderId: '3' });
    const runStart = clock.now;
    clock.now = new Date(clock.now.getTime() + 5 * MINUTE);

    expect(await replica.admin.stats(since)).toEqual([
      {
        saga: 'order',
        blocked: 0,
        running: 1,
        compensating: 0,
        stuck: 1,
        started: 4,
        completed: 1,
        compensated: 1,
        resolved: 0,
        oldestActiveAgeMs: clock.now.getTime() - runStart.getTime(),
        longestIdleActiveMs: clock.now.getTime() - runStart.getTime(),
      },
    ]);
    expect(
      (await replica.admin.list({ status: SAGA_STATUS.completed })).map((item) => item.id).sort(),
    ).toEqual(['done-1', 'old-done']);
    expect((await replica.admin.list({ saga: 'no such saga' })).length).toBe(0);
  });

  it('prune: deletes only finished ones older than the cutoff, the journal together with the instance', async () => {
    await replica.start(definition, 'p-old', { orderId: '1' });
    await pump(clock, [replica]);
    clock.now = new Date(clock.now.getTime() + 60 * MINUTE);
    await stuck('p-stuck');
    await replica.start(definition, 'p-new', { orderId: '2' });
    await pump(clock, [replica]);

    expect(await replica.admin.prune(new Date(clock.now.getTime() - 30 * MINUTE))).toBe(1);

    const { rows } = await database.pool.query<{ id: string }>(
      `SELECT id FROM ${TEST_TABLES.instances} ORDER BY id`,
    );
    expect(rows.map((row) => row.id)).toEqual(['p-new', 'p-stuck']);
    const journal = await database.pool.query<{ n: number }>(
      `SELECT count(*)::int AS n FROM ${TEST_TABLES.journal} WHERE saga_id = 'p-old'`,
    );
    expect(journal.rows[0]?.n).toBe(0);
  });

  it('prune: the batch ceiling covers all finished statuses together; the rest goes to the next call', async () => {
    await replica.start(definition, 'z-done', { orderId: '1' });
    await pump(clock, [replica]);
    script.execute.set('reserve', 'reject');
    await replica.start(definition, 'z-comp', { orderId: '2' });
    await replica.start(definition, 'z-comp2', { orderId: '3' });
    await pump(clock, [replica]);
    script.execute.clear();
    await stuck('z-res');
    await replica.admin.resolve('z-res', 'resolved');
    clock.now = new Date(clock.now.getTime() + 60 * MINUTE);

    // 1 completed + 2 compensated + 1 resolved, a batch of 2: the second status gets
    // the REST of the batch (1), not the whole batch: otherwise the call would delete 3.
    expect(await replica.admin.prune(clock.now, 2)).toBe(2);
    expect(await replica.admin.prune(clock.now, 2)).toBe(2);
    expect(await replica.admin.prune(clock.now, 2)).toBe(0);
  });

  it('stats counts those resolved by hand (resolved) in the window; two parallel prunes do not interfere', async () => {
    const since = clock.now;
    await stuck('r-1');
    await replica.admin.resolve('r-1', 'refund made by hand');
    expect((await replica.admin.stats(since))[0]?.resolved).toBe(1);

    for (const id of ['q-1', 'q-2', 'q-3', 'q-4']) {
      await replica.start(definition, id, { orderId: id });
    }
    await pump(clock, [replica]);
    clock.now = new Date(clock.now.getTime() + 60 * MINUTE);
    const counts = await Promise.all([replica.admin.prune(clock.now, 3), replica.admin.prune(clock.now, 3)]);
    expect(counts[0] + counts[1] + (await replica.admin.prune(clock.now))).toBe(5);
  });

  it('stalledReport and a retry of a stalled one: an active one that has not moved longer than the threshold is visible and retried only explicitly', async () => {
    // A delivery that went DEAD on an infrastructure failure leaves the instance
    // running forever: it is not in stuckReport. Here the "freezing" is a command
    // that nobody delivered.
    await replica.start(definition, 'frozen', { orderId: 'f' });
    const started = clock.now;
    clock.now = new Date(started.getTime() + 5 * MINUTE);

    expect(
      (await replica.admin.stalledReport(4 * MINUTE)).map((item) => [item.id, item.step, item.status]),
    ).toEqual([['frozen', 'reserve', 'running']]);
    expect(await replica.admin.stalledReport(6 * MINUTE)).toEqual([]);
    expect(await replica.admin.stuckReport()).toEqual([]);
    await expect(replica.admin.retry('frozen')).rejects.toThrow(SagaStateError);
    await expect(replica.admin.retry('frozen', null, { stalledForMs: 6 * MINUTE })).rejects.toThrow(
      SagaStateError,
    );

    await replica.admin.retry('frozen', 'the delivery went DEAD', { stalledForMs: 4 * MINUTE });
    await pump(clock, [replica]);

    const shown = await replica.admin.show('frozen');
    expect({
      status: shown?.instance.status,
      retry: shown?.journal.find((entry) => entry.event === 'manual-retry'),
      effects: await effectsOf(database.pool, 'frozen'),
    }).toEqual({
      status: SAGA_STATUS.completed,
      retry: expect.objectContaining({ phase: 'execute', step: 'reserve', generation: 1 }),
      effects: ['reserve:execute', 'notify:execute', 'charge:execute', 'ship:execute'],
    });
  });

  it('retry with a context patch: fields over the old ones, keys go to the journal; manual action hooks run after commit', async () => {
    const hooks: string[] = [];
    const admin = new SagaAdmin({
      db: replica.db,
      transaction: replica.transaction,
      outbox: replica.outbox,
      tables: { instances: TEST_TABLES.instances, journal: TEST_TABLES.journal },
      commandEventType: 'saga.command',
      clock: () => clock.now,
      metrics: {
        manualRetry: (event) =>
          hooks.push(`retry:${event.sagaId}:${String(event.contextPatched)}:${String(event.stalled)}`),
        manualResolve: (event) => hooks.push(`resolve:${event.sagaId}`),
      },
    });
    await stuck('p-patch');
    await expect(admin.retry('p-patch', null, { contextPatch: { amount: 1n } as never })).rejects.toThrow();
    expect(hooks).toEqual([]);

    await admin.retry('p-patch', 'amount corrected', { contextPatch: { orderId: 'corrected' } });
    const shown = await admin.show('p-patch');
    expect({
      orderId: shown?.instance.context.orderId,
      detail: shown?.journal.find((entry) => entry.event === 'manual-retry')?.detail,
    }).toEqual({ orderId: 'corrected', detail: 'amount corrected; context patched: orderId' });

    await stuck('p-res');
    await admin.resolve('p-res', 'by hand');
    expect(hooks).toEqual(['retry:p-patch:true:false', 'resolve:p-res']);
  });

  it('the repair clock is behind the write (made by a replica with its clock ahead): stuckForMs and the oldest age are 0, not negative; counterpart: the correct clock', async () => {
    await stuck('skew-stuck');
    await replica.start(definition, 'skew-active', { orderId: 'a' });
    const behind = new Date(START.getTime() - 10 * MINUTE);
    const after = new Date(clock.now.getTime() + 2 * MINUTE);
    const stuckFor = async (now: Date): Promise<number[]> =>
      (await replica.admin.stuckReport(10, now)).map((item) => item.stuckForMs);
    const age = async (now: Date): Promise<Array<number | null>> =>
      (await replica.admin.stats(new Date(now.getTime() - MINUTE), now)).map((row) => row.oldestActiveAgeMs);
    const { rows } = await database.pool.query<{ updated: Date; created: Date }>(
      `SELECT (SELECT updated_at FROM ${TEST_TABLES.instances} WHERE id = 'skew-stuck') AS updated,
              (SELECT created_at FROM ${TEST_TABLES.instances} WHERE id = 'skew-active') AS created`,
    );
    const updated = rows[0]?.updated.getTime() ?? Number.NaN;
    const created = rows[0]?.created.getTime() ?? Number.NaN;

    expect({
      behind: { stuckFor: await stuckFor(behind), age: await age(behind) },
      after: { stuckFor: await stuckFor(after), age: await age(after) },
    }).toEqual({
      behind: { stuckFor: [0], age: [0] },
      after: { stuckFor: [after.getTime() - updated], age: [after.getTime() - created] },
    });
    expect(after.getTime() - updated).toBeGreaterThan(0);
  });

  it('retry without the orchestrator command type: refused before the write: the instance stays stuck, no commands were added', async () => {
    await stuck('no-type');
    const before = await database.pool.query(`SELECT count(*)::int AS n FROM ${TEST_TABLES.outbox}`);
    const admin = new SagaAdmin({
      db: replica.db,
      transaction: replica.transaction,
      outbox: replica.outbox,
      tables: { instances: TEST_TABLES.instances, journal: TEST_TABLES.journal },
    });

    await expect(admin.retry('no-type')).rejects.toThrow(SagaConfigError);
    // Without an outbox, also refused before the write: the command has nowhere to go.
    const noOutbox = new SagaAdmin({
      db: replica.db,
      transaction: replica.transaction,
      tables: { instances: TEST_TABLES.instances, journal: TEST_TABLES.journal },
      commandEventType: 'saga.command',
    });
    await expect(noOutbox.retry('no-type')).rejects.toThrow(/outbox/);

    const after = await database.pool.query(`SELECT count(*)::int AS n FROM ${TEST_TABLES.outbox}`);
    expect({ status: (await instanceOf(replica, 'no-type')).status, outbox: after.rows[0] }).toEqual({
      status: SAGA_STATUS.stuck,
      outbox: before.rows[0],
    });
  });

  it('stalledReport: finished and stuck ones, however old, are not stalled; only active ones', async () => {
    script.execute.set('notify', 'reject');
    await replica.start(definition, 'done', { orderId: 'd' });
    await pump(clock, [replica]);
    script.execute.clear();
    await stuck('stuck');
    await replica.start(definition, 'idle', { orderId: 'i' });
    clock.now = new Date(clock.now.getTime() + 60 * MINUTE);
    expect([(await instanceOf(replica, 'done')).status, (await instanceOf(replica, 'stuck')).status]).toEqual(
      [SAGA_STATUS.compensated, SAGA_STATUS.stuck],
    );

    expect((await replica.admin.stalledReport(MINUTE)).map((item) => item.id)).toEqual(['idle']);
  });

  it('one waiting for a retry pause is not stalled until its due time (wake_at), after it is stalled', async () => {
    // reserve fails once: a retry after a pause (backoff 1000 ms with half of it random).
    script.execute.set('reserve', 1);
    await replica.start(definition, 'pause', { orderId: 'p' });
    await replica.relay.runOnce();
    const instance = await instanceOf(replica, 'pause');
    const wakeAt = instance.wakeAt?.getTime() ?? 0;
    expect({ attempt: instance.attempt, pauseMs: wakeAt - instance.updatedAt.getTime() }).toEqual({
      attempt: 2,
      pauseMs: 750,
    });
    clock.now = new Date(wakeAt - 1);
    expect(await replica.admin.stalledReport(1)).toEqual([]);
    clock.now = new Date(wakeAt + 2 * MINUTE);
    expect((await replica.admin.stalledReport(MINUTE)).map((item) => item.id)).toEqual(['pause']);
  });

  it('stalledReport: oldest by the LAST MOVE first, not by updated_at', async () => {
    await replica.start(definition, 'moved-early', { orderId: 'a' });
    clock.now = new Date(clock.now.getTime() + MINUTE);
    await replica.start(definition, 'moved-late', { orderId: 'b' });
    // It moved earlier but waits for a later due time: it has been idle for less.
    await database.pool.query(`UPDATE ${TEST_TABLES.instances} SET wake_at = $1 WHERE id = 'moved-early'`, [
      new Date(clock.now.getTime() + 5 * MINUTE),
    ]);
    clock.now = new Date(clock.now.getTime() + 30 * MINUTE);

    expect(
      (await replica.admin.stalledReport(MINUTE)).map((item) => [
        item.id,
        Math.round(item.stuckForMs / MINUTE),
      ]),
    ).toEqual([
      ['moved-late', 30],
      ['moved-early', 25],
    ]);
  });

  it('an idle threshold longer than int4 ms (30 days) is accepted by the API; above the shared ceiling: refused', async () => {
    const days30 = 30 * 24 * 60 * MINUTE;
    await replica.start(definition, 'old', { orderId: 'o' });
    clock.now = new Date(clock.now.getTime() + days30 + MINUTE);
    expect((await replica.admin.stalledReport(days30)).map((item) => item.id)).toEqual(['old']);
    await replica.admin.retry('old', 'a month without movement', { stalledForMs: days30 });
    expect((await instanceOf(replica, 'old')).generation).toBe(1);
    await expect(replica.admin.stalledReport(10 * 365 * 24 * 60 * MINUTE + 1)).rejects.toThrow(
      SagaConfigError,
    );
  });

  it('resolve of a live running one without stalledForMs (and with a threshold larger than the idle time): refused, the instance is untouched; with a threshold: resolved', async () => {
    await replica.start(definition, 'live', { orderId: 'l' });
    clock.now = new Date(clock.now.getTime() + 5 * MINUTE);
    await expect(replica.admin.resolve('live', 'by hand')).rejects.toThrow(SagaStateError);
    await expect(replica.admin.resolve('live', 'by hand', { stalledForMs: 6 * MINUTE })).rejects.toThrow(
      SagaStateError,
    );
    expect((await instanceOf(replica, 'live')).status).toBe(SAGA_STATUS.running);
    // The counterpart: stalled longer than the threshold: it is resolved.
    await replica.admin.resolve('live', 'delivery went DEAD, resolved', { stalledForMs: 4 * MINUTE });
    expect((await instanceOf(replica, 'live')).status).toBe(SAGA_STATUS.resolved);
  });

  it('an idle threshold of 0 or less: refused by the API in retry, resolve and stalledReport: otherwise a live step would start a second time', async () => {
    await replica.start(definition, 'zero', { orderId: 'z' });
    for (const threshold of [0, -1]) {
      await expect(replica.admin.retry('zero', null, { stalledForMs: threshold })).rejects.toThrow(
        SagaConfigError,
      );
      await expect(replica.admin.resolve('zero', 'x', { stalledForMs: threshold })).rejects.toThrow(
        SagaConfigError,
      );
      await expect(replica.admin.stalledReport(threshold)).rejects.toThrow(SagaConfigError);
    }
    const instance = await instanceOf(replica, 'zero');
    expect({ status: instance.status, generation: instance.generation }).toEqual({
      status: SAGA_STATUS.running,
      generation: 0,
    });
    // The counterpart: a threshold of 1 ms is an allowed value (an idle time of 2 ms exceeds the threshold).
    clock.now = new Date(clock.now.getTime() + 2);
    expect((await replica.admin.stalledReport(1)).map((item) => item.id)).toEqual(['zero']);
  });

  it('retry with an empty or blank reason: it is absent from the journal, not "a failure without a description"', async () => {
    await stuck('blank');
    await replica.admin.retry('blank', '   ');
    const shown = await replica.admin.show('blank');
    expect(
      shown?.journal.filter((entry) => entry.event === 'manual-retry').map((entry) => entry.detail),
    ).toEqual([null]);
  });

  describe('CLI', () => {
    let out: string[];
    let err: string[];
    let pools: Pool[];

    const io = (
      env: Record<string, string | undefined> = { SAGA_DATABASE_URL: database.url },
    ): SagaStuckCliIo => ({
      env,
      stdout: (line) => out.push(line),
      stderr: (line) => err.push(line),
      connect: async (url) => {
        const pool = new Pool({ connectionString: url, max: 1 });
        pools.push(pool);
        return {
          executor: pgExecutor(pool),
          transaction: (work) => withPgTransaction(pool, work),
          close: () => pool.end(),
        };
      },
    });
    const TABLES = ['--instances', TEST_TABLES.instances, '--journal', TEST_TABLES.journal];
    const RETRY = [
      ...TABLES,
      '--outbox',
      TEST_TABLES.outbox,
      '--command-type',
      'saga.command',
      '--id',
      'x',
      '--yes',
    ];

    beforeEach(() => {
      out = [];
      err = [];
      pools = [];
    });

    afterEach(async () => {
      await Promise.all(pools.map((pool) => pool.end().catch(() => undefined)));
    });

    it('a wrong call: code 2 and not a single connection', async () => {
      const cases: string[][] = [
        [],
        ['drop', ...TABLES],
        ['list'],
        ['show', ...TABLES],
        ['resolve', ...TABLES, '--id', 'x'],
        ['retry', ...TABLES, '--id', 'x'],
        // Without the command type: a guessed saga.command with custom eventTypes would go DEAD.
        ['retry', ...TABLES, '--outbox', TEST_TABLES.outbox, '--id', 'x', '--yes'],
        ['list', ...TABLES, '--limit', '0'],
        ['list', ...TABLES, '--stalled-ms', '0'],
        // Integers only in digits: Number() would accept `1e3` and `0x10`.
        ['list', ...TABLES, '--limit', '1e3'],
        ['list', ...TABLES, '--limit', '0x10'],
        ['list', ...TABLES, '--limit', '10001'],
        ['prune', ...TABLES, '--yes'],
        ['list', ...TABLES, '--unknown'],
        // A context patch: only for retry, one of two forms, a JSON object with fields.
        ['list', ...TABLES, '--context-patch', '{"a":1}'],
        ['retry', ...RETRY, '--context-patch', '{"a":1}', '--context-patch-file', '/x.json'],
        ['retry', ...RETRY, '--context-patch', '{"a":'],
        ['retry', ...RETRY, '--context-patch', '[1]'],
        ['retry', ...RETRY, '--context-patch', '{}'],
        ['retry', ...RETRY, '--context-patch', '{"a":"\\u0000"}'],
        ['retry', ...RETRY, '--context-patch-file', '/no/such/file.json'],
        // An empty id and wrong names are refused before connecting, not by a database failure with code 1.
        ['show', ...TABLES, '--id', ''],
        ['list', '--instances', 'Bad-Name', '--journal', TEST_TABLES.journal],
        ['list', ...TABLES, '--schema', 'x y'],
        ['retry', ...TABLES, '--outbox', 'out;box', '--command-type', 'saga.command', '--id', 'x'],
        ['retry', ...TABLES, '--outbox', TEST_TABLES.outbox, '--command-type', 'x'.repeat(65), '--id', 'x'],
      ];
      for (const argv of cases) {
        expect(await runSagaStuckCli(argv, io())).toBe(2);
      }
      expect(await runSagaStuckCli(['list', ...TABLES], io({}))).toBe(2);
      expect(pools).toHaveLength(0);
      expect(err).toHaveLength(cases.length + 1);
    });

    it('list → show → retry without --yes changes nothing → retry --yes queues the compensation again', async () => {
      await stuck('c-1');

      expect(await runSagaStuckCli(['list', ...TABLES], io())).toBe(0);
      expect(JSON.parse(out[0] ?? '{}')).toEqual(
        expect.objectContaining({ id: 'c-1', step: 'reserve', saga: 'order' }),
      );
      expect(out.at(-1)).toBe('stuck: 1');

      out = [];
      expect(
        await runSagaStuckCli(
          [
            'retry',
            ...TABLES,
            '--outbox',
            TEST_TABLES.outbox,
            '--command-type',
            'saga.command',
            '--id',
            'c-1',
          ],
          io(),
        ),
      ).toBe(0);
      expect(out.at(-1)).toBe('retry: nothing changed; add --yes');
      expect((await instanceOf(replica, 'c-1')).status).toBe(SAGA_STATUS.stuck);

      expect(
        await runSagaStuckCli(
          [
            'retry',
            ...TABLES,
            '--outbox',
            TEST_TABLES.outbox,
            '--command-type',
            'saga.command',
            '--id',
            'c-1',
            '--note',
            'warehouse is back up',
            '--yes',
          ],
          io(),
        ),
      ).toBe(0);
      await pump(clock, [replica]);

      const done = await replica.admin.show('c-1');
      expect({
        status: done?.instance.status,
        retry: done?.journal.find((e) => e.event === 'manual-retry')?.detail,
      }).toEqual({
        status: SAGA_STATUS.compensated,
        retry: 'warehouse is back up',
      });
    });

    it('retry --context-patch: without --yes only the patch keys; with --yes fields over the old ones, keys in the journal; from a file, the same', async () => {
      await stuck('c-patch');
      await stuck('c-file');
      const retry = (id: string, ...rest: string[]): string[] => [
        'retry',
        ...TABLES,
        '--outbox',
        TEST_TABLES.outbox,
        '--command-type',
        'saga.command',
        '--id',
        id,
        ...rest,
      ];

      expect(
        await runSagaStuckCli(retry('c-patch', '--context-patch', '{"orderId":"secret-42"}'), io()),
      ).toBe(0);
      expect({
        tail: out.slice(-2),
        leaked: out.some((line) => line.includes('secret-42')),
        context: (await instanceOf(replica, 'c-patch')).context.orderId,
      }).toEqual({
        tail: ['retry: context patch, fields orderId', 'retry: nothing changed; add --yes'],
        leaked: false,
        context: 'c-patch',
      });

      expect(
        await runSagaStuckCli(retry('c-patch', '--context-patch', '{"orderId":"corrected"}', '--yes'), io()),
      ).toBe(0);
      const reads: string[] = [];
      expect(
        await runSagaStuckCli(
          retry('c-file', '--context-patch-file', '/patch.json', '--note', 'amount', '--yes'),
          {
            ...io(),
            readFile: async (path) => {
              reads.push(path);
              return '{"orderId":"from file","extra":true}';
            },
          },
        ),
      ).toBe(0);
      const journal = async (id: string): Promise<string | null | undefined> =>
        (await replica.admin.show(id))?.journal.find((entry) => entry.event === 'manual-retry')?.detail;
      expect({
        patched: (await instanceOf(replica, 'c-patch')).context,
        patchedJournal: await journal('c-patch'),
        file: (await instanceOf(replica, 'c-file')).context,
        fileJournal: await journal('c-file'),
        reads,
        err,
      }).toEqual({
        // Fields over the old ones: the reservationId of the reserve step is in place.
        patched: { orderId: 'corrected', reservationId: 'r-c-patch' },
        patchedJournal: 'context patched: orderId',
        file: { orderId: 'from file', extra: true, reservationId: 'r-c-file' },
        fileJournal: 'amount; context patched: orderId, extra',
        reads: ['/patch.json'],
        err: [],
      });
    });

    it('list --stalled-ms: stalled active ones; retry --stalled-ms retries the step in its phase', async () => {
      await replica.start(definition, 'cli-frozen', { orderId: 'z' });
      clock.now = new Date(clock.now.getTime() + 5 * MINUTE);

      expect(await runSagaStuckCli(['list', ...TABLES, '--stalled-ms', String(4 * MINUTE)], io())).toBe(0);
      expect(JSON.parse(out[0] ?? '{}')).toEqual(
        expect.objectContaining({ id: 'cli-frozen', step: 'reserve' }),
      );
      expect(out.at(-1)).toBe('stalled: 1');

      expect(
        await runSagaStuckCli(
          [
            'retry',
            ...TABLES,
            '--outbox',
            TEST_TABLES.outbox,
            '--command-type',
            'saga.command',
            '--id',
            'cli-frozen',
            '--stalled-ms',
            String(4 * MINUTE),
            '--yes',
          ],
          io(),
        ),
      ).toBe(0);
      await pump(clock, [replica]);
      expect((await instanceOf(replica, 'cli-frozen')).status).toBe(SAGA_STATUS.completed);
    });

    it('resolve while a step holds the instance row: code 1 by the lock wait (lock_timeout), not an endless wait', async () => {
      await stuck('cli-held');
      const holder = await database.pool.connect();
      let outcome: number | string;
      try {
        await holder.query('BEGIN');
        await holder.query(`SELECT 1 FROM ${TEST_TABLES.instances} WHERE id = 'cli-held' FOR UPDATE`);
        const run = runSagaStuckCli(
          ['resolve', ...TABLES, '--id', 'cli-held', '--note', 'by hand', '--yes'],
          io(),
        );
        // The wait ceiling is 5 s; without it the call would hang until the row is released.
        const limit = new AbortController();
        outcome = await Promise.race([
          run,
          delay(9_000, 'hangs behind the lock', { signal: limit.signal }).catch(() => 'released'),
        ]);
        limit.abort();
        await holder.query('ROLLBACK');
        await run;
      } finally {
        holder.release();
      }
      expect({ outcome, lockTimeout: err.some((line) => line.includes('55P03')) }).toEqual({
        outcome: 1,
        lockTimeout: true,
      });
    });

    it('--help: help with code 0; stats: a JSON snapshot; prune without --yes deletes nothing, with --yes it deletes', async () => {
      expect(await runSagaStuckCli(['--help'], io())).toBe(0);
      expect(out.at(-1)).toContain('saga-stuck <list|show|retry|resolve|stats|prune>');

      await replica.start(definition, 'cli-done', { orderId: 'd' });
      await pump(clock, [replica]);
      out = [];
      expect(
        await runSagaStuckCli(['stats', ...TABLES, '--since-ms', String(365 * 24 * 60 * MINUTE)], io()),
      ).toBe(0);
      expect(JSON.parse(out[0] ?? '{}')).toEqual(expect.objectContaining({ saga: 'order', completed: 1 }));

      out = [];
      expect(await runSagaStuckCli(['prune', ...TABLES, '--older-than-ms', '1'], io())).toBe(0);
      expect(out.at(-1)).toContain('nothing deleted');
      expect((await replica.admin.list({ saga: 'order' })).length).toBe(1);
      expect(await runSagaStuckCli(['prune', ...TABLES, '--older-than-ms', '1', '--yes'], io())).toBe(0);
      expect(out.at(-1)).toBe('prune: deleted 1');
    });

    it('resolve --yes marks it resolved; a retry over a non-stuck one: code 1 with a reason', async () => {
      await stuck('c-2');

      expect(
        await runSagaStuckCli(['resolve', ...TABLES, '--id', 'c-2', '--note', 'by hand', '--yes'], io()),
      ).toBe(0);
      expect((await instanceOf(replica, 'c-2')).status).toBe(SAGA_STATUS.resolved);

      expect(
        await runSagaStuckCli(
          [
            'retry',
            ...TABLES,
            '--outbox',
            TEST_TABLES.outbox,
            '--command-type',
            'saga.command',
            '--id',
            'c-2',
            '--yes',
          ],
          io(),
        ),
      ).toBe(1);
      expect(err.at(-1)).toContain('is in state resolved');
      // Without --yes, also a refusal with a reason, not "add --yes" for something --yes will refuse.
      out = [];
      expect(
        await runSagaStuckCli(
          [
            'retry',
            ...TABLES,
            '--outbox',
            TEST_TABLES.outbox,
            '--command-type',
            'saga.command',
            '--id',
            'c-2',
          ],
          io(),
        ),
      ).toBe(1);
      expect(out.some((line) => line.includes('add --yes'))).toBe(false);
      expect(await runSagaStuckCli(['resolve', ...TABLES, '--id', 'c-2', '--note', 'once more'], io())).toBe(
        1,
      );
      expect(err.at(-1)).toContain('is in state resolved');
      expect(await runSagaStuckCli(['show', ...TABLES, '--id', 'none'], io())).toBe(1);
    });

    it('--stalled-ms of 30 days (longer than int4 ms): code 0 and a report; above the shared ceiling: code 2 without connecting', async () => {
      const days30 = 30 * 24 * 60 * MINUTE;
      await replica.start(definition, 'month', { orderId: 'm' });
      // The CLI takes the wall clock: "long ago" by the server clock, not by the spec process clock.
      await database.pool.query(
        `UPDATE ${TEST_TABLES.instances} SET updated_at = now() - interval '30 days 1 minute'`,
      );
      expect(await runSagaStuckCli(['list', ...TABLES, '--stalled-ms', String(days30)], io())).toBe(0);
      expect(
        out.map((line) => (line.startsWith('{') ? (JSON.parse(line) as { id: string }).id : line)),
      ).toEqual(['month', 'stalled: 1']);
      expect(
        await runSagaStuckCli(
          ['list', ...TABLES, '--stalled-ms', String(10 * 365 * 24 * 60 * MINUTE + 1)],
          io(),
        ),
      ).toBe(2);
      expect(pools).toHaveLength(1);
    });
  });
});
