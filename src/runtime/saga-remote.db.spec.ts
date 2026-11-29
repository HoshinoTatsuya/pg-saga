import { randomUUID } from 'node:crypto';

import { OUTBOX_ORDERING } from '@hoshinotatsuya/outbox';
import { SAGA_HANDLED } from '../constants/saga-handled.constant';
import { SAGA_STATUS } from '../constants/saga-status.constant';
import { defineSaga } from '../definition/define-saga';
import { SagaStateError } from '../errors/saga-state.error';
import { sagaReplyMessage } from '../remote/saga-reply-message';
import { sagaReplyOf } from '../remote/saga-reply-of';
import {
  type BillingScript,
  billingParticipant,
  newBillingScript,
  paymentSaga,
} from '../testing/billing-participant';
import { startAsV010 } from '../testing/legacy-v010';
import {
  createReplica,
  effectsOf,
  instanceOf,
  journalOf,
  pump,
  recordEffect,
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
import type { SagaCommandMeta } from '../types/saga-command-meta.type';
import { sagaMessageId } from './saga-message-id';

/** A remote step: a command through the outbox, a reply through the inbox, a reply timer through deliverAt. */
describeDb('SagaOrchestrator: remote steps', () => {
  let database: TestDatabase;
  let clock: TestClock;
  let billing: BillingScript;
  let replica: SagaReplica;

  const definition = paymentSaga();
  const lastCommand = (phase: 'execute' | 'compensate'): SagaCommandMeta => {
    const found = billing.received.filter((meta) => meta.phase === phase).at(-1);
    if (found === undefined) {
      throw new Error(`the participant got no commands of phase ${phase}`);
    }
    return found;
  };

  /** Relay passes without moving the clock: the reserve step → sending the command → delivery to the participant. */
  const passes = async (count: number): Promise<void> => {
    for (let pass = 0; pass < count; pass += 1) {
      await replica.relay.runOnce();
    }
  };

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
    billing = newBillingScript();
    replica = createReplica({
      pool: database.pool,
      clock,
      definitions: [definition],
      participants: billingParticipant(billing),
    });
  });

  it('the happy path: a command to the participant, the reply merges data into the context, the next step sees it', async () => {
    await replica.start(definition, 'p-1', { orderId: '1' });
    await pump(clock, [replica]);

    const instance = await instanceOf(replica, 'p-1');
    expect({ status: instance.status, context: instance.context }).toEqual({
      status: SAGA_STATUS.completed,
      context: { orderId: '1', reservationId: 'r-1', chargeId: 'ch-p-1', shipped: 'ch-p-1' },
    });
    expect(await effectsOf(database.pool, 'p-1')).toEqual([
      'reserve:execute',
      'billing:execute',
      'ship:execute',
    ]);
    expect(await journalOf(replica, 'p-1')).toEqual([
      'saga-started',
      'step-completed:reserve',
      'step-dispatched:charge',
      'step-completed:charge',
      'step-completed:ship',
      'saga-completed',
    ]);
    const created = (await instanceOf(replica, 'p-1')).incarnation;
    expect(billing.received.map((meta) => [meta.step, meta.stepKey, meta.attempt, meta.incarnation])).toEqual(
      [['charge', `p-1#${created}:execute:1`, 1, created]],
    );
    // The reply timer fired after the reply and moved nothing.
    const { rows } = await database.pool.query<{ status: string }>(
      `SELECT status FROM ${TEST_TABLES.outbox} WHERE event_type = 'saga.timer'`,
    );
    expect(rows).toEqual([{ status: 'published' }]);
  });

  it('an outbox with FIFO per aggregate: the reply timer holds up neither the command to the participant, nor the reply, nor the next step', async () => {
    // Previously the timer lay in the instance aggregate with deliverAt = +timeoutMs:
    // the aggregate FIFO held the reply and the next command behind it (and with a smaller
    // uuid, the command to the participant itself) until the timer due time, and the step falsely
    // failed by timeout.
    await replica.relay.stop({ deadlineMs: 1_000 });
    replica = createReplica({
      pool: database.pool,
      clock,
      definitions: [definition],
      participants: billingParticipant(billing),
      ordering: OUTBOX_ORDERING.aggregate,
    });
    await replica.start(definition, 'p-fifo', { orderId: '1' });
    await pump(clock, [replica]);

    expect({
      status: (await instanceOf(replica, 'p-fifo')).status,
      journal: await journalOf(replica, 'p-fifo'),
    }).toEqual({
      status: SAGA_STATUS.completed,
      journal: [
        'saga-started',
        'step-completed:reserve',
        'step-dispatched:charge',
        'step-completed:charge',
        'step-completed:ship',
        'saga-completed',
      ],
    });
    expect(billing.received.map((meta) => meta.attempt)).toEqual([1]);
  });

  it('FIFO per aggregate: a late success of an earlier attempt applies at once, not after the deferred retry', async () => {
    await replica.relay.stop({ deadlineMs: 1_000 });
    replica = createReplica({
      pool: database.pool,
      clock,
      definitions: [definition],
      participants: billingParticipant(billing),
      ordering: OUTBOX_ORDERING.aggregate,
    });
    billing.execute.push('silent');
    await replica.start(definition, 'p-late-fifo', { orderId: '1' });
    await passes(6);
    const first = lastCommand('execute');
    // The timer of attempt 1 matured: a retry is queued with a pause (deliverAt in the future).
    clock.now = new Date(clock.now.getTime() + 30_001);
    await passes(3);
    expect((await instanceOf(replica, 'p-late-fifo')).attempt).toBe(2);

    // The reply is written LATER than the deferred retry (in the same millisecond the order
    // would be decided by the uuid: the test would check chance, not FIFO).
    clock.now = new Date(clock.now.getTime() + 1);
    await replica.transaction(async (tx) => {
      await replica.outbox.enqueue(
        tx,
        [sagaReplyMessage(sagaReplyOf(first, { ok: true, data: { chargeId: 'late' } }))],
        clock.now,
      );
    });
    await pump(clock, [replica]);

    const instance = await instanceOf(replica, 'p-late-fifo');
    expect({
      status: instance.status,
      chargeId: instance.context.chargeId,
      commands: billing.received.filter((meta) => meta.phase === 'execute').length,
    }).toEqual({ status: SAGA_STATUS.completed, chargeId: 'late', commands: 1 });
  });

  it('prune before the reply timer due time: the timer of a deleted instance is stale, not retries and DEAD', async () => {
    await replica.start(definition, 'p-pruned', { orderId: '1' });
    // Until silence WITHOUT moving the clock: the saga finishes, the reply timer waits for its due time.
    for (let round = 0; round < 50; round += 1) {
      if ((await replica.relay.runOnce()).claimed === 0) {
        break;
      }
    }
    expect((await instanceOf(replica, 'p-pruned')).status).toBe(SAGA_STATUS.completed);
    const pending = await database.pool.query<{ status: string }>(
      `SELECT status FROM ${TEST_TABLES.outbox} WHERE event_type = 'saga.timer'`,
    );
    expect(pending.rows).toEqual([{ status: 'pending' }]);

    expect(await replica.admin.prune(new Date(clock.now.getTime() + 1))).toBe(1);
    await pump(clock, [replica]);

    // Previously: SagaNotFoundError on every delivery, retries and DEAD.
    const { rows } = await database.pool.query<{ status: string }>(
      `SELECT status FROM ${TEST_TABLES.outbox} WHERE event_type = 'saga.timer'`,
    );
    expect(rows).toEqual([{ status: 'published' }]);
    // A reply to a deleted instance is stale too, not a delivery failure.
    const sent = billing.received[0];
    if (sent === undefined) {
      throw new Error('the participant did not get the command');
    }
    expect(
      await replica.orchestrator.handleReply(sagaReplyOf({ ...sent, commandId: randomUUID() }, { ok: true })),
    ).toBe(SAGA_HANDLED.stale);
  });

  it('a command to a participant cannot be written to the outbox (BigInt): a step failure without retries and a compensation, not DEAD and running forever', async () => {
    const broken = defineSaga<{ orderId: string }>('payment-bigint', { version: 1 })
      .step('reserve', {
        execute: async (args) => {
          await recordEffect(args.tx, args.sagaId, 'reserve', 'execute', args.attempt);
        },
        compensate: (args) => recordEffect(args.tx, args.sagaId, 'reserve', 'compensate', args.attempt),
      })
      .remoteStep('charge', {
        command: () => ({ eventType: 'billing.charge', payload: { amount: 10n } }),
        timeoutMs: 30_000,
      })
      .build();
    await replica.relay.stop({ deadlineMs: 1_000 });
    replica = createReplica({ pool: database.pool, clock, definitions: [broken] });
    await replica.start(broken, 'p-bigint', { orderId: '1' });
    await pump(clock, [replica]);

    expect({
      status: (await instanceOf(replica, 'p-bigint')).status,
      journal: await journalOf(replica, 'p-bigint'),
      effects: await effectsOf(database.pool, 'p-bigint'),
    }).toEqual({
      status: SAGA_STATUS.compensated,
      journal: [
        'saga-started',
        'step-completed:reserve',
        'step-failed:charge',
        'step-compensated:reserve',
        'saga-compensated',
      ],
      effects: ['reserve:execute', 'reserve:compensate'],
    });
  });

  it('a participant reply with data that cannot be saved (NUL): a failure with an unknown outcome: the step itself is compensated too', async () => {
    billing.execute.push('silent');
    await replica.start(definition, 'p-nul', { orderId: '1' });
    await passes(3);
    const command = lastCommand('execute');

    expect(
      await replica.orchestrator.handleReply(
        sagaReplyOf(command, { ok: true, data: { chargeId: 'a\u0000b' } }),
      ),
    ).toBe(SAGA_HANDLED.failureRecorded);
    await pump(clock, [replica]);

    expect({
      status: (await instanceOf(replica, 'p-nul')).status,
      refunds: billing.received.filter((meta) => meta.phase === 'compensate').length,
    }).toEqual({ status: SAGA_STATUS.compensated, refunds: 1 });
  });

  it('the same id after prune: the participant gets a NEW step key and does the step again instead of returning the outcome of the previous saga', async () => {
    await replica.start(definition, 'p-reuse', { orderId: '1' });
    await pump(clock, [replica]);
    clock.now = new Date(clock.now.getTime() + 60 * 60_000);
    expect(await replica.admin.prune(clock.now)).toBe(1);
    clock.now = new Date(clock.now.getTime() + 1);
    await replica.start(definition, 'p-reuse', { orderId: '2' });
    await pump(clock, [replica]);

    const keys = billing.received.filter((meta) => meta.phase === 'execute').map((meta) => meta.stepKey);
    expect({
      status: (await instanceOf(replica, 'p-reuse')).status,
      distinctKeys: new Set(keys).size,
      billingEffects: (await effectsOf(database.pool, 'p-reuse')).filter((e) => e === 'billing:execute')
        .length,
      // There are two participant effects, one per incarnation (the test effect table is shared).
    }).toEqual({ status: SAGA_STATUS.completed, distinctKeys: 2, billingEffects: 2 });
  });

  it('an instance of an earlier package version (steps is an array of names) lives out with the earlier step key format', async () => {
    await startAsV010(replica, definition, 'p-legacy', { orderId: '1' });
    await pump(clock, [replica]);

    const sent = billing.received.find((meta) => meta.sagaId === 'p-legacy');
    const instance = await instanceOf(replica, 'p-legacy');
    expect({
      key: sent?.stepKey,
      sent: sent?.incarnation,
      status: instance.status,
      incarnation: instance.incarnation,
    }).toEqual({
      key: 'p-legacy:execute:1',
      sent: undefined,
      incarnation: null,
      status: SAGA_STATUS.completed,
    });
  });

  it('a late success of an earlier attempt of a FINISHED saga: stale without a late-reply entry', async () => {
    billing.execute.push('silent');
    await replica.start(definition, 'p-done-late', { orderId: '1' });
    await passes(6);
    const first = lastCommand('execute');
    await pump(clock, [replica]);
    expect((await instanceOf(replica, 'p-done-late')).status).toBe(SAGA_STATUS.completed);

    expect(await replica.orchestrator.handleReply(sagaReplyOf(first, { ok: true }))).toBe(SAGA_HANDLED.stale);
    expect((await journalOf(replica, 'p-done-late')).at(-1)).toBe('saga-completed');
  });

  it('a COMPENSATION success of the current generation of a running saga (a forgery or a participant error): stale without late-reply', async () => {
    billing.execute.push('silent');
    await replica.start(definition, 'p-forged', { orderId: '1' });
    await passes(6);
    const charge = lastCommand('execute');
    const journal = await journalOf(replica, 'p-forged');

    // The id is as the orchestrator would issue it for this address: otherwise the incarnation check
    // would filter out the reply, and the "there was no compensation" check would prove nothing.
    const forged = sagaReplyOf(
      {
        ...charge,
        phase: 'compensate',
        commandId: sagaMessageId.remote({
          ...charge,
          phase: 'compensate',
          incarnation: (await instanceOf(replica, 'p-forged')).incarnation,
        }),
      },
      { ok: true },
    );
    expect(await replica.orchestrator.handleReply(forged)).toBe(SAGA_HANDLED.stale);
    expect({
      status: (await instanceOf(replica, 'p-forged')).status,
      journal: await journalOf(replica, 'p-forged'),
    }).toEqual({ status: SAGA_STATUS.running, journal });
  });

  it('a reply of a generation BEFORE a manual retry of a stalled one: stale and a late-reply entry with its generation', async () => {
    billing.execute.push('silent');
    await replica.start(definition, 'p-gen-late', { orderId: '1' });
    await passes(6);
    const first = lastCommand('execute');
    clock.now = new Date(clock.now.getTime() + 5 * 60_000);
    await replica.admin.retry('p-gen-late', 'stalled', { stalledForMs: 4 * 60_000 });

    expect(await replica.orchestrator.handleReply(sagaReplyOf(first, { ok: true }))).toBe(SAGA_HANDLED.stale);
    const shown = await replica.admin.show('p-gen-late');
    expect(shown?.journal.at(-1)).toEqual(
      expect.objectContaining({ event: 'late-reply', generation: 0, phase: 'execute' }),
    );
  });

  it('stalledReport: one waiting for a reply timer is not stalled until the timer due time, after it is stalled', async () => {
    // Previously the snapshot looked only at updated_at, and sending a command did not touch
    // the row: a saga normally waiting for a reply (timeoutMs 30 s) after 20 s with
    // a threshold of 10 s counted as stalled and could be "retried" by an operator.
    billing.execute.push('silent');
    await replica.start(definition, 'p-wait', { orderId: '1' });
    await passes(6);
    const dispatchedAt = clock.now.getTime();

    clock.now = new Date(dispatchedAt + 20_000);
    expect(await replica.admin.stalledReport(10_000)).toEqual([]);
    await expect(replica.admin.retry('p-wait', null, { stalledForMs: 10_000 })).rejects.toThrow(
      SagaStateError,
    );

    clock.now = new Date(dispatchedAt + 45_000);
    expect((await replica.admin.stalledReport(10_000)).map((item) => item.id)).toEqual(['p-wait']);
  });

  it('cancel of a running saga: a new generation, a refund for the sent command, compensations; a late reply is stale', async () => {
    billing.execute.push('silent');
    await replica.start(definition, 'p-cancel', { orderId: '1' });
    await passes(6);
    const charge = lastCommand('execute');
    const generation = (await instanceOf(replica, 'p-cancel')).generation;

    const result = await replica.transaction((tx) =>
      replica.orchestrator.cancel(tx, 'p-cancel', 'the customer cancelled the order'),
    );
    // The new generation is the boundary for messages from before the cancellation (a command, a timer,
    // a reply), independent of the phase: compensations go with it, not with the previous one.
    expect((await instanceOf(replica, 'p-cancel')).generation).toBe(generation + 1);
    expect(result).toEqual({ cancelled: true, status: SAGA_STATUS.compensating });
    await pump(clock, [replica]);
    expect(lastCommand('compensate').generation).toBe(generation + 1);
    expect(await replica.orchestrator.handleReply(sagaReplyOf(charge, { ok: true }))).toBe(
      SAGA_HANDLED.stale,
    );

    const instance = await instanceOf(replica, 'p-cancel');
    expect({
      status: instance.status,
      failure: instance.failure,
      refunds: billing.received.filter((meta) => meta.phase === 'compensate').length,
      journal: (await journalOf(replica, 'p-cancel')).filter(
        (e) => e.startsWith('saga-') || e.startsWith('step-compensated'),
      ),
    }).toEqual({
      status: SAGA_STATUS.compensated,
      failure: 'cancelled: the customer cancelled the order',
      refunds: 1,
      journal: [
        'saga-started',
        'saga-cancelled',
        'step-compensated:charge',
        'step-compensated:reserve',
        'saga-compensated',
      ],
    });
    const done = await replica.transaction((tx) => replica.orchestrator.cancel(tx, 'p-cancel', 'once more'));
    expect(done).toEqual({ cancelled: false, status: SAGA_STATUS.compensated });
  });

  it('a duplicate reply: two simultaneous applications of one reply: one applied, one duplicate; the step moved once', async () => {
    billing.execute.push('silent');
    await replica.start(definition, 'p-d', { orderId: 'd' });
    await passes(3);
    const reply = sagaReplyOf(lastCommand('execute'), { ok: true, data: { chargeId: 'ch-d' } });

    const results = await Promise.all([
      replica.orchestrator.handleReply(reply),
      replica.orchestrator.handleReply(reply),
    ]);
    const third = await replica.orchestrator.handleReply(reply);

    expect(results.sort()).toEqual([SAGA_HANDLED.applied, SAGA_HANDLED.duplicate].sort());
    expect(third).toBe(SAGA_HANDLED.duplicate);
    expect(
      (await journalOf(replica, 'p-d')).filter((entry) => entry === 'step-completed:charge'),
    ).toHaveLength(1);
    const { rows } = await database.pool.query<{ n: number }>(
      `SELECT count(*)::int AS n FROM ${TEST_TABLES.outbox}
        WHERE event_type = 'saga.command' AND payload->>'stepIndex' = '2'`,
    );
    expect(rows[0]?.n).toBe(1);
  });

  it('timer: no reply: a step retry; a reply to an earlier attempt with a refusal no longer changes anything', async () => {
    billing.execute.push('silent');
    await replica.start(definition, 'p-t', { orderId: 't' });
    await passes(3);
    const first = lastCommand('execute');
    await pump(clock, [replica]);

    expect((await instanceOf(replica, 'p-t')).status).toBe(SAGA_STATUS.completed);
    expect(billing.received.map((meta) => meta.attempt)).toEqual([1, 2]);
    expect((await journalOf(replica, 'p-t')).filter((entry) => entry.endsWith(':charge'))).toEqual([
      'step-dispatched:charge',
      'step-timed-out:charge',
      'step-dispatched:charge',
      'step-completed:charge',
    ]);
    const stale = await replica.orchestrator.handleReply(
      sagaReplyOf(first, { ok: false, error: 'too late' }),
    );
    expect(stale).toBe(SAGA_HANDLED.stale);
    expect((await instanceOf(replica, 'p-t')).status).toBe(SAGA_STATUS.completed);
  });

  it.each([
    ['a success of an earlier attempt is accepted', true, SAGA_HANDLED.applied, 'ship'],
    ['a refusal of an earlier attempt is stale', false, SAGA_HANDLED.stale, 'charge'],
  ] as const)(
    'a reply to an earlier attempt while the next one is awaited: %s',
    async (_label, ok, handled, step) => {
      billing.execute.push('silent', 'silent');
      await replica.start(definition, 'p-l', { orderId: 'l' });
      await passes(3);
      const first = lastCommand('execute');
      // The timer of the first attempt: the clock to its due time gives a retry; to the pause due time, the command and the delivery of the second.
      clock.now = new Date(clock.now.getTime() + 30_000);
      await passes(1);
      clock.now = new Date(clock.now.getTime() + 1_000);
      await passes(2);
      expect(billing.received.map((meta) => meta.attempt)).toEqual([1, 2]);

      const result = await replica.orchestrator.handleReply(
        ok
          ? sagaReplyOf(first, { ok: true, data: { chargeId: 'ch-late' } })
          : sagaReplyOf(first, { ok: false, error: 'old' }),
      );

      const instance = await instanceOf(replica, 'p-l');
      expect({ result, step: instance.steps[instance.stepIndex], attempt: instance.attempt }).toEqual({
        result: handled,
        step,
        attempt: ok ? 1 : 2,
      });
    },
  );

  it('timeouts exhausted the retries: the outcome is unknown: the step itself is compensated, then the finished ones, in order', async () => {
    billing.execute.push('silent', 'silent');
    await replica.start(definition, 'p-u', { orderId: 'u' });
    await pump(clock, [replica]);

    const instance = await instanceOf(replica, 'p-u');
    expect({ status: instance.status, failure: instance.failure }).toEqual({
      status: SAGA_STATUS.compensated,
      failure: 'no participant reply within 30000 ms',
    });
    expect(await effectsOf(database.pool, 'p-u')).toEqual([
      'reserve:execute',
      'billing:compensate',
      'reserve:compensate',
    ]);
    const created = (await instanceOf(replica, 'p-u')).incarnation;
    expect(lastCommand('compensate')).toEqual(
      expect.objectContaining({
        step: 'charge',
        stepKey: `p-u#${created}:compensate:1`,
        executeStepKey: `p-u#${created}:execute:1`,
      }),
    );
  });

  it('a final participant refusal: the step is NOT done: only the ones finished before it are compensated', async () => {
    billing.execute.push('reject');
    await replica.start(definition, 'p-r', { orderId: 'r' });
    await pump(clock, [replica]);

    expect((await instanceOf(replica, 'p-r')).status).toBe(SAGA_STATUS.compensated);
    expect(await effectsOf(database.pool, 'p-r')).toEqual(['reserve:execute', 'reserve:compensate']);
    expect(billing.received.map((meta) => meta.phase)).toEqual(['execute']);
  });

  it('a refusal with a retry: the second participant attempt goes through', async () => {
    billing.execute.push('fail');
    await replica.start(definition, 'p-f', { orderId: 'f' });
    await pump(clock, [replica]);

    expect((await instanceOf(replica, 'p-f')).status).toBe(SAGA_STATUS.completed);
    expect(billing.received.map((meta) => meta.attempt)).toEqual([1, 2]);
  });

  it('a timer of an EARLIER attempt (its refusal already came as a reply) is stale; a timer of the current one is a failure by timeout', async () => {
    billing.execute.push('fail', 'silent');
    await replica.start(definition, 'p-o', { orderId: 'o' });
    // reserve → sending attempt 1 → a participant refusal → the reply: a retry after a pause.
    await passes(4);
    clock.now = new Date(clock.now.getTime() + 1_000);
    await passes(2);
    expect(billing.received.map((meta) => meta.attempt)).toEqual([1, 2]);
    const { rows } = await database.pool.query<{ payload: { attempt: number } }>(
      `SELECT payload FROM ${TEST_TABLES.outbox} WHERE event_type = 'saga.timer' ORDER BY (payload->>'attempt')::int`,
    );
    expect(rows.map((row) => row.payload.attempt)).toEqual([1, 2]);

    expect(await replica.orchestrator.handle('saga.timer', rows[0]?.payload)).toBe(SAGA_HANDLED.stale);
    const waiting = await instanceOf(replica, 'p-o');
    expect({ status: waiting.status, attempt: waiting.attempt }).toEqual({
      status: SAGA_STATUS.running,
      attempt: 2,
    });
    expect(await replica.orchestrator.handle('saga.timer', rows[1]?.payload)).toBe(
      SAGA_HANDLED.failureRecorded,
    );
    expect((await instanceOf(replica, 'p-o')).status).toBe(SAGA_STATUS.compensating);
  });

  it('a late COMPENSATION success of a stuck one: late-reply in the journal; a manual retry gets a reply to the duplicate and finishes', async () => {
    // Previously late-reply was written only for the execute phase: a refund made by the
    // participant of a stuck instance was lost silently, and a participant following the
    // README example did not reply to a duplicate stepKey: the manual retry got stuck again.
    // The charge outcome is unknown (timeouts): the step itself is compensated: a refund.
    billing.execute.push('silent', 'silent');
    billing.compensate.push('silent', 'silent');
    await replica.start(definition, 'p-refund', { orderId: 'r' });
    await pump(clock, [replica]);
    expect((await instanceOf(replica, 'p-refund')).status).toBe(SAGA_STATUS.stuck);
    const refund = lastCommand('compensate');
    // The cancellation carries the execution key: the participant finds what to undo, although the charge outcome is unknown.
    expect(refund.executeStepKey).toBe(billing.received.find((meta) => meta.phase === 'execute')?.stepKey);

    expect(await replica.orchestrator.handleReply(sagaReplyOf(refund, { ok: true }))).toBe(
      SAGA_HANDLED.stale,
    );
    const shown = await replica.admin.show('p-refund');
    expect(shown?.journal.at(-1)).toEqual(
      expect.objectContaining({ event: 'late-reply', phase: 'compensate', step: 'charge' }),
    );

    await replica.admin.retry('p-refund', 'refund confirmed');
    await pump(clock, [replica]);
    expect((await instanceOf(replica, 'p-refund')).status).toBe(SAGA_STATUS.compensated);
  });

  it('a success that came after the compensations began is stale, with a late-reply entry in the journal', async () => {
    billing.execute.push('silent', 'silent');
    billing.compensate.push('silent', 'silent');
    await replica.start(definition, 'p-x', { orderId: 'x' });
    await passes(3);
    const first = lastCommand('execute');
    await pump(clock, [replica]);
    expect((await instanceOf(replica, 'p-x')).status).toBe(SAGA_STATUS.stuck);

    expect(
      await replica.orchestrator.handleReply(
        sagaReplyOf(first, { ok: true, data: { chargeId: 'too late' } }),
      ),
    ).toBe(SAGA_HANDLED.stale);
    expect((await journalOf(replica, 'p-x')).at(-1)).toBe('late-reply:charge');
    expect((await instanceOf(replica, 'p-x')).status).toBe(SAGA_STATUS.stuck);
  });

  it('attempt 1 without a reply (the outcome is unknown), attempt 2 a final refusal: the remote step itself is compensated too', async () => {
    billing.execute.push('silent', 'reject');
    await replica.start(definition, 'p-silent-reject', { orderId: '1' });
    await pump(clock, [replica]);

    const journal = await journalOf(replica, 'p-silent-reject');
    expect(journal).toEqual([
      'saga-started',
      'step-completed:reserve',
      'step-dispatched:charge',
      'step-timed-out:charge',
      'step-dispatched:charge',
      'step-failed:charge',
      'step-dispatched:charge',
      'step-compensated:charge',
      'step-compensated:reserve',
      'saga-compensated',
    ]);
    expect(billing.received.filter((meta) => meta.phase === 'compensate')).toHaveLength(1);
    // The counterpart: a final refusal on the first attempt (the outcome is known): the step is not compensated.
    billing.execute.push('reject');
    await replica.start(definition, 'p-reject', { orderId: '2' });
    await pump(clock, [replica]);
    expect((await journalOf(replica, 'p-reject')).filter((entry) => entry.endsWith(':charge'))).toEqual([
      'step-dispatched:charge',
      'step-failed:charge',
    ]);
  });
});
