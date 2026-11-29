import { SAGA_STATUS } from '../constants/saga-status.constant';
import { defineSaga } from '../definition/define-saga';
import { SagaConfigError } from '../errors/saga-config.error';
import { billingParticipant, newBillingScript } from '../testing/billing-participant';
import {
  createReplica,
  effectsOf,
  instanceOf,
  journalOf,
  pump,
  recordEffect,
  START,
  type TestClock,
} from '../testing/saga-rig';
import {
  createSagaSchema,
  createTestDatabase,
  describeDb,
  rejectionOf,
  TEST_TABLES,
  type TestDatabase,
  truncateSagaSchema,
  waitForLockWaiters,
} from '../testing/saga-test-database';
import { sagaMessageId } from './saga-message-id';

/** Cancelling a running saga: what is compensated, what is written to the journal, when the hook is called. */
describeDb('SagaOrchestrator.cancel', () => {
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

  /** a and b are local with a compensation; b waits for `gate` (if set) and fails. */
  const twoLocal = (gate?: { entered: () => void; release: Promise<void> }) =>
    defineSaga<{ orderId: string }>('two-local', { version: 1 })
      .step('a', {
        execute: async (args) => {
          await recordEffect(args.tx, args.sagaId, 'a', 'execute', args.attempt);
        },
        compensate: (args) => recordEffect(args.tx, args.sagaId, 'a', 'compensate', args.attempt),
      })
      .step('b', {
        execute: async (args) => {
          await recordEffect(args.tx, args.sagaId, 'b', 'execute', args.attempt);
          if (gate !== undefined) {
            gate.entered();
            await gate.release;
            throw new Error('b failed');
          }
        },
        compensate: (args) => recordEffect(args.tx, args.sagaId, 'b', 'compensate', args.attempt),
      })
      .build();

  it('on a local step with a compensation that is not done yet: only the done one (a) is compensated, not it (b)', async () => {
    const definition = twoLocal();
    const replica = createReplica({ pool: database.pool, clock, definitions: [definition] });
    await replica.start(definition, 'c-local', { orderId: '1' });
    await replica.relay.runOnce();
    expect((await instanceOf(replica, 'c-local')).stepIndex).toBe(1);
    await replica.transaction((tx) => replica.orchestrator.cancel(tx, 'c-local', 'customer'));
    await pump(clock, [replica]);

    expect({
      status: (await instanceOf(replica, 'c-local')).status,
      effects: await effectsOf(database.pool, 'c-local'),
    }).toEqual({ status: SAGA_STATUS.compensated, effects: ['a:execute', 'a:compensate'] });
  });

  it('a remote step WITHOUT a compensation, the command was sent: uncompensated-uncertain in the journal, as on a timeout', async () => {
    const billing = newBillingScript();
    billing.execute.push('silent');
    const definition = defineSaga<{ orderId: string }>('bare-remote', { version: 1 })
      .step('reserve', {
        execute: async (args) => recordEffect(args.tx, args.sagaId, 'reserve', 'execute', args.attempt),
        compensate: (args) => recordEffect(args.tx, args.sagaId, 'reserve', 'compensate', args.attempt),
      })
      .remoteStep('charge', {
        command: ({ stepKey }) => ({ eventType: 'billing.charge', payload: { stepKey } }),
        timeoutMs: 60_000,
      })
      .build();
    const replica = createReplica({
      pool: database.pool,
      clock,
      definitions: [definition],
      participants: billingParticipant(billing),
    });
    await replica.start(definition, 'c-bare', { orderId: '1' });
    for (let pass = 0; pass < 6; pass += 1) {
      await replica.relay.runOnce();
    }
    expect(billing.received.length).toBe(1);
    await replica.transaction((tx) => replica.orchestrator.cancel(tx, 'c-bare', 'changed my mind'));
    await pump(clock, [replica]);

    expect(await journalOf(replica, 'c-bare')).toEqual([
      'saga-started',
      'step-completed:reserve',
      'step-dispatched:charge',
      'saga-cancelled',
      'uncompensated-uncertain:charge',
      'step-compensated:reserve',
      'saga-compensated',
    ]);
  });

  it('nothing to compensate: compensated at once, and the compensated hook fires once, after the orchestrator commit; with compensations, also once', async () => {
    const events: string[] = [];
    const definition = twoLocal();
    const replica = createReplica({
      pool: database.pool,
      clock,
      definitions: [definition],
      metrics: {
        compensated: (event) => events.push(`compensated:${event.sagaId}:${String(event.failure)}`),
      },
    });
    // c-full: step a is done (there is something to compensate); c-fresh: nothing yet.
    await replica.start(definition, 'c-full', { orderId: '2' });
    await replica.relay.runOnce();
    await replica.start(definition, 'c-fresh', { orderId: '3' });
    const empty = await replica.transaction((tx) =>
      replica.orchestrator.cancel(tx, 'c-fresh', 'changed my mind'),
    );
    const full = await replica.transaction((tx) =>
      replica.orchestrator.cancel(tx, 'c-full', 'changed my mind'),
    );
    expect({ empty, full, before: events }).toEqual({
      empty: { cancelled: true, status: SAGA_STATUS.compensated },
      full: { cancelled: true, status: SAGA_STATUS.compensating },
      before: [],
    });
    await pump(clock, [replica]);

    expect(events.sort()).toEqual([
      'compensated:c-fresh:cancelled: changed my mind',
      'compensated:c-full:cancelled: changed my mind',
    ]);
    expect(await journalOf(replica, 'c-fresh')).toEqual([
      'saga-started',
      'saga-cancelled',
      'saga-compensated',
    ]);
  });

  it.each([
    SAGA_STATUS.compensating,
    SAGA_STATUS.completed,
    SAGA_STATUS.compensated,
    SAGA_STATUS.stuck,
    SAGA_STATUS.resolved,
  ])(
    'not running (%s): changes nothing: no generation, no status, no journal, no command',
    async (status) => {
      const definition = twoLocal();
      const replica = createReplica({ pool: database.pool, clock, definitions: [definition] });
      await replica.start(definition, 'c-idle', { orderId: '1' });
      await database.pool.query(`UPDATE ${TEST_TABLES.instances} SET status = $1`, [status]);
      const outboxBefore = (await database.pool.query(`SELECT id FROM ${TEST_TABLES.outbox}`)).rowCount;

      const result = await replica.transaction((tx) =>
        replica.orchestrator.cancel(tx, 'c-idle', 'changed my mind'),
      );
      const instance = await instanceOf(replica, 'c-idle');
      expect({
        result,
        status: instance.status,
        generation: instance.generation,
        journal: await journalOf(replica, 'c-idle'),
        outbox: (await database.pool.query(`SELECT id FROM ${TEST_TABLES.outbox}`)).rowCount,
      }).toEqual({
        result: { cancelled: false, status },
        status,
        generation: 0,
        journal: ['saga-started'],
        outbox: outboxBefore,
      });
    },
  );

  it('no instance: { cancelled: false, status: null }', async () => {
    const replica = createReplica({ pool: database.pool, clock, definitions: [twoLocal()] });
    expect(
      await replica.transaction((tx) => replica.orchestrator.cancel(tx, 'c-none', 'changed my mind')),
    ).toEqual({
      cancelled: false,
      status: null,
    });
  });

  it('the cancellation notification checks the generation: a command with the same address of the PREVIOUS generation is stale, the hook is not called', async () => {
    const events: string[] = [];
    const definition = twoLocal();
    const replica = createReplica({
      pool: database.pool,
      clock,
      definitions: [definition],
      metrics: { compensated: (event) => events.push(event.sagaId) },
    });
    await replica.start(definition, 'c-notice', { orderId: '1' });
    await replica.transaction((tx) => replica.orchestrator.cancel(tx, 'c-notice', 'changed my mind'));
    const instance = await instanceOf(replica, 'c-notice');
    expect({ status: instance.status, generation: instance.generation }).toEqual({
      status: SAGA_STATUS.compensated,
      generation: 1,
    });
    // The notification address (compensation, the step and attempt of the cancellation), but generation 0,
    // and the id this incarnation would issue for generation 0.
    const address = {
      sagaId: 'c-notice',
      generation: 0,
      phase: 'compensate',
      stepIndex: 0,
      attempt: 1,
    } as const;
    const handled = await replica.orchestrator.handle('saga.command', {
      ...address,
      commandId: sagaMessageId.command({ ...address, incarnation: instance.incarnation }),
    });
    expect({ handled, events }).toEqual({ handled: 'stale', events: [] });
    // The counterpart: the real notification: the hook fires once.
    await pump(clock, [replica]);
    expect(events).toEqual(['c-notice']);
  });

  it('a new generation above int4: SagaConfigError before the write, not a server refusal in the caller transaction', async () => {
    const definition = twoLocal();
    const replica = createReplica({ pool: database.pool, clock, definitions: [definition] });
    await replica.start(definition, 'c-int4', { orderId: '1' });
    await database.pool.query(`UPDATE ${TEST_TABLES.instances} SET generation = 2147483647`);
    const error = await rejectionOf(
      replica.transaction((tx) => replica.orchestrator.cancel(tx, 'c-int4', 'changed my mind')),
    );
    expect(error).toBeInstanceOf(SagaConfigError);
    expect(await journalOf(replica, 'c-int4')).toEqual(['saga-started']);
  });

  it('a step failure during a cancellation: the cancellation waited for the row and went through: the failure of the rolled-back step is no longer recorded', async () => {
    let entered: () => void = () => undefined;
    const inside = new Promise<void>((resolve) => {
      entered = resolve;
    });
    let release: () => void = () => undefined;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    const definition = twoLocal({ entered: () => entered(), release: gate });
    const replica = createReplica({ pool: database.pool, clock, definitions: [definition] });
    await replica.start(definition, 'c-race', { orderId: '1' });
    await replica.relay.runOnce();
    const stepRun = replica.relay.runOnce();
    await inside;
    const cancelRun = replica.transaction((tx) =>
      replica.orchestrator.cancel(tx, 'c-race', 'changed my mind'),
    );
    await waitForLockWaiters(database.pool, 'FOR UPDATE', 1);
    release();
    await stepRun;
    expect(await cancelRun).toEqual({ cancelled: true, status: SAGA_STATUS.compensating });
    await pump(clock, [replica]);

    expect({
      journal: await journalOf(replica, 'c-race'),
      effects: await effectsOf(database.pool, 'c-race'),
    }).toEqual({
      journal: [
        'saga-started',
        'step-completed:a',
        'saga-cancelled',
        'step-compensated:a',
        'saga-compensated',
      ],
      effects: ['a:execute', 'a:compensate'],
    });
  });

  it('an own cancellation moment earlier than the last move: the mark does not go back (updated_at, the journal, finished_at no earlier than created_at); Invalid Date is refused before the write', async () => {
    const definition = twoLocal();
    const replica = createReplica({ pool: database.pool, clock, definitions: [definition] });
    await replica.start(definition, 'c-at', { orderId: '1' });
    await replica.relay.runOnce();
    const before = await instanceOf(replica, 'c-at');
    const past = new Date('2000-01-01T00:00:00.000Z');
    await replica.transaction((tx) => replica.orchestrator.cancel(tx, 'c-at', 'customer', past));
    const after = await instanceOf(replica, 'c-at');
    const cancelled = (await replica.admin.show('c-at'))?.journal.find(
      (entry) => entry.event === 'saga-cancelled',
    );
    expect({
      updated: after.updatedAt.getTime() >= before.updatedAt.getTime(),
      journal: cancelled?.at.getTime() === after.updatedAt.getTime(),
      notBeforeCreated: after.updatedAt.getTime() >= after.createdAt.getTime(),
    }).toEqual({ updated: true, journal: true, notBeforeCreated: true });

    await replica.start(definition, 'c-nan', { orderId: '2' });
    await expect(
      replica.transaction((tx) => replica.orchestrator.cancel(tx, 'c-nan', 'customer', new Date(Number.NaN))),
    ).rejects.toBeInstanceOf(SagaConfigError);
    expect((await instanceOf(replica, 'c-nan')).status).toBe(SAGA_STATUS.running);
  });
});
