import { CommitOutcomeUnknownError } from '@hoshinotatsuya/pg-runtime';
import { sql } from 'drizzle-orm';
import { drizzle } from 'drizzle-orm/node-postgres';
import { integer, pgTable, serial, text } from 'drizzle-orm/pg-core';
import { Client } from 'pg';
import { SAGA_STATUS } from '../constants/saga-status.constant';
import { defineSaga } from '../definition/define-saga';
import { sagaQuery } from '../store/saga-query';
import {
  createReplica,
  effectsOf,
  instanceOf,
  journalOf,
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
import type { SagaTransactionRunner } from '../types/saga-transaction-runner.type';
import { sagaTransactionRunner } from './saga-transaction-runner';

const ALL_EXECUTED = ['reserve:execute', 'notify:execute', 'charge:execute', 'ship:execute'];

/** A break in the middle of a step and an unknown COMMIT outcome: the saga continues, the step is not duplicated. */
describeDb('SagaOrchestrator: infrastructure failures', () => {
  let database: TestDatabase;
  let clock: TestClock;
  let script: FailureScript;
  let release: () => void;

  /** A gate inside the charge step of the first attempt: the step stands until the check releases it. */
  const gateCharge = (): Promise<number> =>
    new Promise((entered) => {
      const gate = new Promise<void>((resolve) => {
        release = resolve;
      });
      script.inside = async (step, args) => {
        if (step !== 'charge' || args.attempt !== 1 || script.inside === undefined) {
          return;
        }
        script.inside = undefined;
        const { rows } = await sagaQuery(args.tx, sql`SELECT pg_backend_pid() AS pid`);
        entered(Number((rows[0] as { pid: number }).pid));
        await gate;
      };
    });

  const terminate = async (pid: number): Promise<void> => {
    const admin = new Client({ connectionString: database.adminUrl });
    await admin.connect();
    try {
      const { rows } = await admin.query<{ done: boolean }>('SELECT pg_terminate_backend($1) AS done', [pid]);
      expect(rows[0]?.done).toBe(true);
    } finally {
      await admin.end();
    }
  };

  const commandRow = async (stepIndex: number) =>
    (
      await database.pool.query<{ status: string; attempts: number }>(
        `SELECT status, attempts FROM ${TEST_TABLES.outbox}
          WHERE event_type = 'saga.command' AND payload->>'stepIndex' = $1 AND payload->>'attempt' = '1'`,
        [String(stepIndex)],
      )
    ).rows;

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
    release = () => undefined;
  });

  afterEach(() => {
    release();
    script.inside = undefined;
  });

  it('the step connection was broken by the server in the middle of the step: the effect rolled back, a delivery retry finishes the saga without a second step', async () => {
    const definition = orderSaga(script);
    const replica = createReplica({ pool: database.newPool(4), clock, definitions: [definition] });
    const entered = gateCharge();
    await replica.start(definition, 'k-1', { orderId: 'k' });

    const running = pump(clock, [replica]);
    await terminate(await entered);
    release();
    await running;

    const instance = await instanceOf(replica, 'k-1');
    expect({ status: instance.status, failure: instance.failure }).toEqual({
      status: SAGA_STATUS.completed,
      failure: null,
    });
    expect(await effectsOf(database.pool, 'k-1')).toEqual(ALL_EXECUTED);
    // A break is not a step failure: the step attempt is not spent, the outbox delivery retried
    // (outbox attempts is the number of failed deliveries).
    expect((await journalOf(replica, 'k-1')).filter((entry) => entry.endsWith(':charge'))).toEqual([
      'step-completed:charge',
    ]);
    expect(await commandRow(2)).toEqual([{ status: 'published', attempts: 1 }]);
  });

  it('the process died in the middle of a step (the code stopped, the connection was broken): a new process after the takeover window finishes the saga', async () => {
    const definition = orderSaga(script);
    const dead = createReplica({ pool: database.newPool(4), clock, definitions: [definition] });
    const entered = gateCharge();
    await dead.start(definition, 'k-2', { orderId: 'k' });
    await dead.relay.runOnce();
    await dead.relay.runOnce();
    // The third pass reaches the charge step and stops inside it forever: the process "died".
    const abandoned = dead.relay.runOnce();
    await terminate(await entered);
    expect(await commandRow(2)).toEqual([{ status: 'dispatching', attempts: 0 }]);

    // A new process: its own pool, its own definition (a new object with the same steps and version).
    const restarted = createReplica({ pool: database.newPool(4), clock, definitions: [orderSaga(script)] });
    await pump(clock, [restarted]);

    expect((await instanceOf(restarted, 'k-2')).status).toBe(SAGA_STATUS.completed);
    expect(await effectsOf(database.pool, 'k-2')).toEqual(ALL_EXECUTED);
    expect(
      (await journalOf(restarted, 'k-2')).filter((entry) => entry === 'step-completed:charge'),
    ).toHaveLength(1);
    // The "dead" code wakes up: its connection is gone, its marks do not find their claim.
    release();
    await abandoned;
    expect(await effectsOf(database.pool, 'k-2')).toEqual(ALL_EXECUTED);
  });

  describe('CommitOutcomeUnknownError on the step transaction', () => {
    /**
     * A transaction wrapper: on the transaction where the charge step ran,
     * `committed`: COMMIT went through, the caller gets "the outcome is unknown";
     * `rolled-back`: the transaction rolled back, the caller gets the same failure.
     * Both realities are possible with a break after sending COMMIT.
     */
    const unknownOutcome =
      (mode: 'committed' | 'rolled-back', state: { armed: boolean; sawCharge: boolean }) =>
      (inner: SagaTransactionRunner): SagaTransactionRunner =>
      async <T>(work: Parameters<SagaTransactionRunner>[0]): Promise<T> => {
        const cut = new Error('break after sending COMMIT');
        state.sawCharge = false;
        if (mode === 'committed') {
          const result = (await inner(work)) as T;
          if (state.armed && state.sawCharge) {
            state.armed = false;
            throw new CommitOutcomeUnknownError(cut);
          }
          return result;
        }
        try {
          return (await inner(async (tx) => {
            const result = await work(tx);
            if (state.armed && state.sawCharge) {
              state.armed = false;
              throw cut;
            }
            return result;
          })) as T;
        } catch (error) {
          throw error === cut ? new CommitOutcomeUnknownError(cut) : error;
        }
      };

    it.each(['committed', 'rolled-back'] as const)(
      'outcome %s: the saga reaches the end, the charge step is done exactly once',
      async (mode) => {
        const state = { armed: true, sawCharge: false };
        script.inside = async (step) => {
          if (step === 'charge') {
            state.sawCharge = true;
          }
        };
        const definition = orderSaga(script);
        const replica = createReplica({
          pool: database.pool,
          clock,
          definitions: [definition],
          transaction: unknownOutcome(mode, state),
        });
        await replica.start(definition, `u-${mode}`, { orderId: 'u' });

        await pump(clock, [replica]);

        expect(state.armed).toBe(false);
        expect((await instanceOf(replica, `u-${mode}`)).status).toBe(SAGA_STATUS.completed);
        expect(await effectsOf(database.pool, `u-${mode}`)).toEqual(ALL_EXECUTED);
        expect((await journalOf(replica, `u-${mode}`)).filter((entry) => entry.endsWith(':charge'))).toEqual([
          'step-completed:charge',
        ]);
        expect(await commandRow(2)).toEqual([{ status: 'published', attempts: 1 }]);
      },
    );

    /**
     * Atomicity: the step transaction rolled back AFTER the step and the transition were
     * written: neither the effect, nor the record of the step, nor the move of the
     * instance, nor the next command remains.
     */
    it('a rollback of the step transaction removes everything together: the effect, the journal, the state, the next command', async () => {
      const state = { armed: true, sawCharge: false };
      script.inside = async (step) => {
        if (step === 'charge') {
          state.sawCharge = true;
        }
      };
      const definition = orderSaga(script);
      const replica: SagaReplica = createReplica({
        pool: database.pool,
        clock,
        definitions: [definition],
        transaction: unknownOutcome('rolled-back', state),
      });
      await replica.start(definition, 'a-1', { orderId: 'a' });
      for (let pass = 0; pass < 3; pass += 1) {
        await replica.relay.runOnce();
      }

      expect(state.armed).toBe(false);
      const instance = await instanceOf(replica, 'a-1');
      expect({
        step: instance.steps[instance.stepIndex],
        attempt: instance.attempt,
        context: instance.context,
      }).toEqual({ step: 'charge', attempt: 1, context: { orderId: 'a', reservationId: 'r-a' } });
      expect(await effectsOf(database.pool, 'a-1')).toEqual(['reserve:execute', 'notify:execute']);
      expect(await journalOf(replica, 'a-1')).toEqual([
        'saga-started',
        'step-completed:reserve',
        'step-completed:notify',
      ]);
      const { rows } = await database.pool.query<{ n: number }>(
        `SELECT count(*)::int AS n FROM ${TEST_TABLES.outbox}
          WHERE event_type = 'saga.command' AND payload->>'stepIndex' = '3'`,
      );
      expect(rows[0]?.n).toBe(0);
    });
  });

  /**
   * The last step query is started late: without the remaining-budget ceiling it would run on the
   * server for its whole statement_timeout (the whole step ceiling), ROLLBACK
   * would wait behind it, and recording the failure would not get the instance row in time:
   * the failure is not recorded, the attempt is not spent, the step is retried until DEAD.
   * The row wait belongs to the RUNNER (the transaction applies it), not to the orchestrator.
   */
  describe('the step query ceiling is the rest of the step budget', () => {
    const effects = pgTable('effects', {
      id: serial('id').primaryKey(),
      sagaId: text('saga_id').notNull(),
      step: text('step').notNull(),
      phase: text('phase').notNull(),
      attempt: integer('attempt').notNull(),
    });

    it.each(['execute', 'builder'] as const)(
      'the second query (%s) is started 100 ms before the 8 s step ceiling: step-timed-out is recorded by the same relay pass',
      async (via) => {
        let calls = 0;
        const definition = defineSaga<{ x: number }>(`late-${via === 'execute' ? 'e' : 'b'}`, { version: 1 })
          .step('a', {
            execute: async ({ tx, sagaId }) => {
              calls += 1;
              await tx.execute(sql`SELECT pg_sleep(7.9)`);
              if (via === 'execute') {
                await tx.execute(sql`SELECT pg_sleep(7.9)`);
              } else {
                await (tx as unknown as ReturnType<typeof drizzle>).insert(effects).values({
                  sagaId,
                  step: sql`(SELECT 'a' FROM pg_sleep(7.9))`,
                  phase: 'execute',
                  attempt: 1,
                });
              }
              return { a: 1 };
            },
            timeoutMs: 8_000,
            retry: { maxAttempts: 2, backoffMs: 1_000 },
          })
          .build();
        const pool = database.newPool(4);
        const replica = createReplica({
          pool,
          clock,
          definitions: [definition],
          transaction: () => sagaTransactionRunner(drizzle({ client: pool }), { lockTimeoutMs: 1_000 }),
        });
        await replica.start(definition, 'late-1', { x: 1 });

        await replica.relay.runOnce();

        expect({ calls, journal: await journalOf(replica, 'late-1') }).toEqual({
          calls: 1,
          journal: ['saga-started', 'step-timed-out:a'],
        });
        const { rows } = await database.pool.query<{ status: string; attempts: number }>(
          `SELECT status, attempts FROM ${TEST_TABLES.outbox}
            WHERE event_type = 'saga.command' AND payload->>'attempt' = '1'`,
        );
        expect(rows).toEqual([{ status: 'published', attempts: 0 }]);
        // The late query does not run on the server: the ceiling cut it there too.
        const active = await database.pool.query<{ n: number }>(
          `SELECT count(*)::int AS n FROM pg_stat_activity
            WHERE state = 'active' AND query LIKE '%pg_sleep(7.9)%' AND pid <> pg_backend_pid()`,
        );
        expect(active.rows[0]?.n).toBe(0);
      },
      30_000,
    );
  });
});
