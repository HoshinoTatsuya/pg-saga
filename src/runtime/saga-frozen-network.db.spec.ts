import { setTimeout as sleep } from 'node:timers/promises';

import { FaultProxy } from '@hoshinotatsuya/fault-kit/tcp';
import { OutboxInbox, OutboxRelay, OutboxStore } from '@hoshinotatsuya/outbox';
import { sql } from 'drizzle-orm';
import { drizzle } from 'drizzle-orm/node-postgres';
import { Pool } from 'pg';
import { SagaAdmin } from '../admin/saga-admin';
import { SAGA_STATUS } from '../constants/saga-status.constant';
import { defineSaga } from '../definition/define-saga';
import { SagaConfigError } from '../errors/saga-config.error';
import { START, type TestClock } from '../testing/saga-rig';
import {
  createSagaSchema,
  createTestDatabase,
  describeDb,
  TEST_TABLES,
  type TestDatabase,
  truncateSagaSchema,
} from '../testing/saga-test-database';
import { SagaOrchestrator } from './saga-orchestrator';
import { sagaTransactionRunner } from './saga-transaction-runner';

/** The relay delivery ceiling in the suite, which is also the orchestrator transaction idle ceiling. */
const DELIVERY_MS = 5_000;
const LOCK_MS = 1_000;
const TABLES = { instances: TEST_TABLES.instances, journal: TEST_TABLES.journal };

/**
 * A frozen replica network in the middle of a step (FaultProxy: bytes do not flow, the sockets are
 * open). The client releases the connection by its own timeouts, but the server does not
 * see this: the session stays "idle in transaction" with the instance row lock and
 * the inbox key. Only the transaction idle ceiling releases it, which the
 * orchestrator sets equal to the relay delivery ceiling, and it also does not cut
 * a LEGITIMATE step waiting between its own queries.
 */
describeDb('SagaOrchestrator: a frozen network and transaction idle time', () => {
  let database: TestDatabase;
  let clock: TestClock;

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
  });

  /** An orchestrator with ITS OWN transaction (without `deps.transaction`) and a relay over the pool. */
  const replicaOn = (pool: Pool, definitions: ReturnType<typeof holdSaga>[]) => {
    const db = drizzle({ client: pool });
    const outbox = new OutboxStore(db, { table: TEST_TABLES.outbox, deliveryTimeoutMs: DELIVERY_MS });
    const orchestrator = new SagaOrchestrator({
      db,
      outbox,
      inbox: new OutboxInbox(db, { table: TEST_TABLES.inbox }),
      tables: TABLES,
      lockTimeoutMs: LOCK_MS,
      clock: () => clock.now,
      logger: { warn: () => undefined },
    });
    for (const definition of definitions) {
      orchestrator.register(definition);
    }
    const relay = new OutboxRelay({
      store: outbox,
      deliver: async (delivery) => {
        await orchestrator.handle(delivery.eventType, delivery.payload);
      },
      clock: () => clock.now,
      logger: { log: () => undefined, warn: () => undefined, error: () => undefined },
    });
    const admin = new SagaAdmin({ db, transaction: sagaTransactionRunner(db), tables: TABLES });
    return { db, outbox, orchestrator, relay, admin };
  };

  /** A step: a query, then a wait outside the database for `idleMs` (transaction idle time), then a query. */
  const holdSaga = (name: string, idleMs: number, timeoutMs: number, entered: () => void = () => undefined) =>
    defineSaga<{ orderId: string }>(name, { version: 1 })
      .step('hold', {
        execute: async ({ tx, signal }) => {
          await tx.execute(sql`SELECT 1`);
          entered();
          await sleep(idleMs, undefined, { signal }).catch(() => undefined);
          await tx.execute(sql`SELECT 2`);
          return { held: true };
        },
        timeoutMs,
        retry: { maxAttempts: 1 },
      })
      .build();

  const startOn = async (
    replica: ReturnType<typeof replicaOn>,
    definition: ReturnType<typeof holdSaga>,
    id: string,
  ) =>
    sagaTransactionRunner(replica.db)((tx) =>
      replica.orchestrator.start(tx, definition, { id, input: { orderId: '1' } }),
    );

  it('the replica network froze in the middle of a step: the instance row is released by the idle ceiling, a cancellation goes through while the network is down', async () => {
    const url = new URL(database.url);
    const proxy = await FaultProxy.start({ host: url.hostname, port: Number(url.port) });
    url.hostname = proxy.host;
    url.port = String(proxy.port);
    const frozenPool = new Pool({ connectionString: url.toString(), max: 4 });
    frozenPool.on('error', () => undefined);
    let entered: () => void = () => undefined;
    const inStep = new Promise<void>((resolve) => {
      entered = resolve;
    });
    // The step is longer than its ceiling: the client abandons it by the timeout, but ROLLBACK
    // will not reach the server through the frozen network.
    const definition = holdSaga('frozen', 60_000, 1_500, () => entered());
    const healthy = replicaOn(database.pool, [definition]);
    const flaky = replicaOn(frozenPool, [definition]);
    try {
      await startOn(healthy, definition, 'z-1');
      const delivery = flaky.relay.runOnce().catch(() => undefined);
      await inStep;
      proxy.freeze();
      const passedBeforeFreeze = proxy.stats().bytesToUpstream + proxy.stats().bytesToClient;
      // A cancellation from the application, in its own transaction with a 1 s lock wait;
      // attempts with a margin for the idle ceiling (5 s) and the client ROLLBACK ceiling.
      const attempts: string[] = [];
      for (let attempt = 0; attempt < 10 && !attempts.at(-1)?.startsWith('cancel'); attempt += 1) {
        attempts.push(
          await sagaTransactionRunner(healthy.db, { lockTimeoutMs: LOCK_MS })((tx) =>
            healthy.orchestrator.cancel(tx, 'z-1', 'the customer changed their mind'),
          ).then(
            (result) => `cancel ${result.status}`,
            (error: { code?: string; cause?: { code?: string } }) =>
              `fail ${error.code ?? error.cause?.code ?? '?'}`,
          ),
        );
      }
      const frozenSessions = await database.pool.query<{ n: number }>(
        `SELECT count(*)::int AS n FROM pg_stat_activity
          WHERE datname = current_database() AND state LIKE 'idle in transaction%'`,
      );
      // The network is still down: the cancellation was released by the server, not by a thawed client.
      expect({
        cancelled: attempts.at(-1),
        bytesSinceFreeze: proxy.stats().bytesToUpstream + proxy.stats().bytesToClient - passedBeforeFreeze,
        idleInTransaction: frozenSessions.rows[0]?.n,
      }).toEqual({
        cancelled: `cancel ${SAGA_STATUS.compensated}`,
        bytesSinceFreeze: 0,
        idleInTransaction: 0,
      });
      // The sample did not degenerate: the row was held: the first attempts failed on the lock wait.
      expect(attempts[0]).toBe('fail 55P03');
      proxy.thaw();
      const limit = new AbortController();
      await Promise.race([
        delivery,
        sleep(20_000, undefined, { signal: limit.signal }).catch(() => undefined),
      ]);
      limit.abort();
      expect((await healthy.admin.show('z-1'))?.instance.status).toBe(SAGA_STATUS.compensated);
    } finally {
      proxy.thaw();
      // A client stuck in a delivery may not return to the pool: the cleanup has a ceiling.
      const ended = new AbortController();
      await Promise.race([
        frozenPool.end().catch(() => undefined),
        sleep(3_000, undefined, { signal: ended.signal }).catch(() => undefined),
      ]);
      ended.abort();
      await proxy.close();
    }
  }, 60_000);

  it('counterpart: a legitimate step waiting between its own queries longer than the lock wait is not cut', async () => {
    // An idle time of 1.5 s with a step ceiling of 1.8 s and an idle (= delivery) ceiling of 5 s.
    const definition = holdSaga('patient', 1_500, 1_800);
    const replica = replicaOn(database.pool, [definition]);
    await startOn(replica, definition, 'p-1');
    await replica.relay.runOnce();
    const instance = await replica.admin.show('p-1');
    expect({ status: instance?.instance.status, held: instance?.instance.context.held }).toEqual({
      status: SAGA_STATUS.completed,
      held: true,
    });
  }, 30_000);

  it('register: a local step no shorter than the transaction idle ceiling of its runner is refused at startup', () => {
    const db = drizzle({ client: database.pool });
    const orchestrator = new SagaOrchestrator({
      db,
      outbox: new OutboxStore(db, { table: TEST_TABLES.outbox, deliveryTimeoutMs: 60_000 }),
      inbox: new OutboxInbox(db, { table: TEST_TABLES.inbox }),
      tables: TABLES,
      transaction: sagaTransactionRunner(db, { idleInTransactionTimeoutMs: 20_000 }),
    });
    expect(() => orchestrator.register(holdSaga('long', 0, 30_000))).toThrow(SagaConfigError);
    // The counterpart: a step shorter than the idle ceiling is accepted.
    expect(() => orchestrator.register(holdSaga('short', 0, 15_000))).not.toThrow();
  });
});
