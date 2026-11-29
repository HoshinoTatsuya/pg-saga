import { SAGA_HANDLED } from '../constants/saga-handled.constant';
import { SAGA_STATUS } from '../constants/saga-status.constant';
import { sagaReplyOf } from '../remote/saga-reply-of';
import { billingParticipant, newBillingScript, paymentSaga } from '../testing/billing-participant';
import {
  createReplica,
  effectsOf,
  instanceOf,
  journalOf,
  pump,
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
import { newScript, orderSaga } from '../testing/test-sagas';
import { sagaMessageId } from './saga-message-id';

const HOUR = 3_600_000;

/**
 * The incarnation (random at start) is part of the message ids AND of the "does the instance wait for
 * this message" check: after prune and a new start with the same id the timer and the reply
 * of the previous incarnation with the same address do not apply to the new instance.
 */
describeDb('SagaOrchestrator: messages of a previous incarnation of the same id', () => {
  let database: TestDatabase;
  let clock: TestClock;

  /** paymentSaga with a one-hour reply timer and no step retries. */
  const definition = (() => {
    const base = paymentSaga();
    return {
      ...base,
      steps: base.steps.map((step) =>
        step.name === 'charge'
          ? { ...step, timeoutMs: HOUR, retry: { ...step.retry, maxAttempts: 1 } }
          : step,
      ),
    } as typeof base;
  })();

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

  const passes = async (replica: ReturnType<typeof createReplica>, count: number): Promise<void> => {
    for (let pass = 0; pass < count; pass += 1) {
      await replica.relay.runOnce();
    }
  };

  it('a timer of the previous incarnation (due in an hour) matured when the NEW one waits for a reply to the same step: stale', async () => {
    const billing = newBillingScript();
    const replica = createReplica({
      pool: database.pool,
      clock,
      definitions: [definition],
      participants: billingParticipant(billing),
    });
    // Incarnation 1 finishes in seconds; its reply timer waits for an hour.
    await replica.start(definition, 'order:1', { orderId: '1' });
    await passes(replica, 10);
    expect((await instanceOf(replica, 'order:1')).status).toBe(SAGA_STATUS.completed);
    clock.now = new Date(START.getTime() + 10 * 60_000);
    expect(await replica.admin.prune(new Date(clock.now.getTime() - 5 * 60_000))).toBe(1);
    // Incarnation 2: the participant is silent (the reply is still on its way).
    billing.execute.push('silent');
    await replica.start(definition, 'order:1', { orderId: '1' });
    await passes(replica, 10);
    // An hour since the first send: the timer of the PREVIOUS incarnation matures.
    clock.now = new Date(START.getTime() + HOUR + 1_000);
    await passes(replica, 10);

    const instance = await instanceOf(replica, 'order:1');
    expect({
      status: instance.status,
      stepIndex: instance.stepIndex,
      // It waits for its own timer: +10 min + an hour.
      wakeAt: instance.wakeAt?.getTime(),
      journal: await journalOf(replica, 'order:1'),
    }).toEqual({
      status: SAGA_STATUS.running,
      stepIndex: 1,
      wakeAt: START.getTime() + 10 * 60_000 + HOUR,
      journal: ['saga-started', 'step-completed:reserve', 'step-dispatched:charge'],
    });
    // The sample did not degenerate: the timer of the previous incarnation really was delivered.
    const { rows } = await database.pool.query<{ n: number }>(
      `SELECT count(*)::int AS n FROM ${TEST_TABLES.outbox} WHERE event_type = 'saga.timer' AND status = 'published'`,
    );
    expect(rows[0]?.n).toBe(1);
  });

  it('a delayed reply of the previous incarnation is stale: the data is not merged, the step is not passed, the journal of the new one is untouched', async () => {
    const billing = newBillingScript();
    billing.execute.push('silent');
    const replica = createReplica({
      pool: database.pool,
      clock,
      definitions: [definition],
      participants: billingParticipant(billing),
    });
    await replica.start(definition, 'order:2', { orderId: '2' });
    await passes(replica, 10);
    const old = billing.received[0];
    if (old === undefined) {
      throw new Error('the participant did not get the command of incarnation 1');
    }
    // Incarnation 1: a timeout and compensations; deleted.
    clock.now = new Date(START.getTime() + HOUR + 1_000);
    await pump(clock, [replica]);
    expect((await instanceOf(replica, 'order:2')).status).toBe(SAGA_STATUS.compensated);
    clock.now = new Date(clock.now.getTime() + 10 * 60_000);
    expect(await replica.admin.prune(new Date(clock.now.getTime() - 60_000))).toBe(1);
    billing.execute.push('silent');
    await replica.start(definition, 'order:2', { orderId: '2' });
    await passes(replica, 10);
    const fresh = billing.received.at(-1);
    // The counterpart: the address of the new one is the same as the previous one's; only the incarnation tells them apart.
    expect({ ...fresh, commandId: '', stepKey: '', incarnation: 0 }).toEqual({
      ...old,
      commandId: '',
      stepKey: '',
      incarnation: 0,
    });

    const handled = await replica.orchestrator.handleReply(
      sagaReplyOf(old, { ok: true, data: { chargeId: 'OLD-CHARGE' } }),
    );
    const instance = await instanceOf(replica, 'order:2');
    expect({
      handled,
      status: instance.status,
      stepIndex: instance.stepIndex,
      chargeId: instance.context.chargeId,
      journal: await journalOf(replica, 'order:2'),
    }).toEqual({
      handled: SAGA_HANDLED.stale,
      status: SAGA_STATUS.running,
      stepIndex: 1,
      chargeId: undefined,
      journal: ['saga-started', 'step-completed:reserve', 'step-dispatched:charge'],
    });
    // The counterpart: a reply to a command of the NEW incarnation applies.
    if (fresh === undefined) {
      throw new Error('the participant did not get the command of incarnation 2');
    }
    expect(
      await replica.orchestrator.handleReply(sagaReplyOf(fresh, { ok: true, data: { chargeId: 'NEW' } })),
    ).toBe(SAGA_HANDLED.applied);
    expect((await instanceOf(replica, 'order:2')).context.chargeId).toBe('NEW');
  });

  it('the same id after prune with a FROZEN clock and an explicit start now: the new instance moves, the step keys differ', async () => {
    // A counterpart of real usage: consumer tests with a frozen clock
    // and a start `now` from the event time: both incarnations have the same
    // creation moment. An incarnation derived from it would give the same message ids: the outbox
    // would consider the first command a duplicate, the inbox already handled.
    const billing = newBillingScript();
    const replica = createReplica({
      pool: database.pool,
      clock,
      definitions: [definition],
      participants: billingParticipant(billing),
    });
    const startAt = (id: string) =>
      replica.transaction((tx) =>
        replica.orchestrator.start(tx, definition, { id, input: { orderId: '9' } }, new Date(START)),
      );
    expect(await startAt('order:9')).toEqual({ started: true });
    await passes(replica, 10);
    const first = await instanceOf(replica, 'order:9');
    expect(first.status).toBe(SAGA_STATUS.completed);
    expect(await replica.admin.prune(new Date(START.getTime() + 1))).toBe(1);

    expect(await startAt('order:9')).toEqual({ started: true });
    await passes(replica, 10);
    const second = await instanceOf(replica, 'order:9');
    expect({
      status: second.status,
      createdAt: second.createdAt.getTime(),
      sameIncarnation: second.incarnation === first.incarnation,
      keys: [...new Set(billing.received.map((meta) => meta.stepKey))].length,
      clockMoved: clock.now.getTime() - START.getTime(),
    }).toEqual({
      status: SAGA_STATUS.completed,
      createdAt: START.getTime(),
      sameIncarnation: false,
      keys: 2,
      clockMoved: 0,
    });
  });

  it('the same id after prune with a frozen clock, a local saga: the steps of the second incarnation are done', async () => {
    const script = newScript();
    const local = orderSaga(script);
    const replica = createReplica({ pool: database.pool, clock, definitions: [local] });
    for (const round of [1, 2]) {
      await replica.start(local, 'order:local', { orderId: 'l' });
      await passes(replica, 12);
      expect({ round, status: (await instanceOf(replica, 'order:local')).status }).toEqual({
        round,
        status: SAGA_STATUS.completed,
      });
      if (round === 1) {
        expect(await replica.admin.prune(new Date(START.getTime() + 1))).toBe(1);
      }
    }
    // The effects of both incarnations: every step twice (once per incarnation).
    expect(await effectsOf(database.pool, 'order:local')).toEqual([
      'reserve:execute',
      'notify:execute',
      'charge:execute',
      'ship:execute',
      'reserve:execute',
      'notify:execute',
      'charge:execute',
      'ship:execute',
    ]);
  });

  it('an instance started by 0.1.0 (a format 1 key): an in-flight reply and timer with ids of its format apply', async () => {
    const billing = newBillingScript();
    billing.execute.push('silent', 'silent');
    const replica = createReplica({
      pool: database.pool,
      clock,
      definitions: [definition],
      participants: billingParticipant(billing),
    });
    await replica.start(definition, 'legacy-reply', { orderId: '3' });
    await replica.start(definition, 'legacy-timer', { orderId: '4' });
    await passes(replica, 12);
    // Rows as 0.1.0 writes them: steps is an array of names.
    await database.pool.query(
      `UPDATE ${TEST_TABLES.instances} SET steps = '["reserve","charge","ship"]'::jsonb`,
    );
    const address = (sagaId: string) =>
      ({ sagaId, generation: 0, phase: 'execute', stepIndex: 1, attempt: 1, incarnation: null }) as const;
    const sent = billing.received.find((meta) => meta.sagaId === 'legacy-reply');
    if (sent === undefined) {
      throw new Error('the participant did not get the command');
    }
    expect(
      await replica.orchestrator.handleReply(
        sagaReplyOf(
          { ...sent, commandId: sagaMessageId.remote(address('legacy-reply')) },
          { ok: true, data: { chargeId: 'legacy' } },
        ),
      ),
    ).toBe(SAGA_HANDLED.applied);
    const { incarnation: _none, ...timer } = address('legacy-timer');
    expect(
      await replica.orchestrator.handle('saga.timer', {
        ...timer,
        commandId: sagaMessageId.timer(address('legacy-timer')),
      }),
    ).toBe(SAGA_HANDLED.failureRecorded);
    expect({
      reply: (await instanceOf(replica, 'legacy-reply')).stepIndex,
      timer: await journalOf(replica, 'legacy-timer'),
    }).toEqual({
      reply: 2,
      timer: ['saga-started', 'step-completed:reserve', 'step-dispatched:charge', 'step-timed-out:charge'],
    });
  });

  it('counterpart: a 0.2.0 instance does not accept a reply with an id of the 0.1.0 format (without an incarnation)', async () => {
    const billing = newBillingScript();
    billing.execute.push('silent');
    const replica = createReplica({
      pool: database.pool,
      clock,
      definitions: [definition],
      participants: billingParticipant(billing),
    });
    await replica.start(definition, 'fresh', { orderId: '4' });
    await passes(replica, 10);
    const sent = billing.received[0];
    if (sent === undefined) {
      throw new Error('the participant did not get the command');
    }
    const legacyRemote = sagaMessageId.remote({
      sagaId: 'fresh',
      generation: 0,
      phase: 'execute',
      stepIndex: 1,
      attempt: 1,
      incarnation: null,
    });
    expect(
      await replica.orchestrator.handleReply(sagaReplyOf({ ...sent, commandId: legacyRemote }, { ok: true })),
    ).toBe(SAGA_HANDLED.stale);
    expect((await instanceOf(replica, 'fresh')).stepIndex).toBe(1);
  });
});
