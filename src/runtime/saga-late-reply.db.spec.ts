import { SAGA_HANDLED } from '../constants/saga-handled.constant';
import { SAGA_STATUS } from '../constants/saga-status.constant';
import { defineSaga } from '../definition/define-saga';
import { SagaStepRejectedError } from '../errors/saga-step-rejected.error';
import { sagaReplyOf } from '../remote/saga-reply-of';
import {
  type BillingScript,
  billingParticipant,
  newBillingScript,
  paymentSaga,
} from '../testing/billing-participant';
import {
  createReplica,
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
  type TestDatabase,
  truncateSagaSchema,
} from '../testing/saga-test-database';
import type { SagaCommandMeta } from '../types/saga-command-meta.type';

/**
 * Counterparts of the `late-reply` detector on REAL histories: a late duplicate of a step
 * (of compensations) already done by another attempt or generation is not
 * an event for a rolling-back, a rolled-back or a finished saga. Next to them is
 * what stays an event (a success the saga did not account for).
 */
describeDb('late-reply: duplicates of what is done are not an event', () => {
  let database: TestDatabase;
  let clock: TestClock;
  let billing: BillingScript;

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
  });

  const passes = async (replica: SagaReplica, count: number): Promise<void> => {
    for (let pass = 0; pass < count; pass += 1) {
      await replica.relay.runOnce();
    }
  };

  const command = (phase: 'execute' | 'compensate', attempt: number, generation = 0): SagaCommandMeta => {
    const found = billing.received.find(
      (meta) => meta.phase === phase && meta.attempt === attempt && meta.generation === generation,
    );
    if (found === undefined) {
      throw new Error(
        `the participant did not get ${phase} of attempt ${attempt} of generation ${generation}`,
      );
    }
    return found;
  };

  const lateReplies = async (replica: SagaReplica, id: string): Promise<string[]> =>
    (await journalOf(replica, id)).filter((event) => event.startsWith('late-reply'));

  it('a rolling-back and a rolled-back saga: a duplicate of a passed step and a duplicate of a done compensation: no entry', async () => {
    // reserve → charge (a participant) → ship (a final refusal): a rollback after the passed charge.
    const definition = defineSaga<{ orderId: string }>('late-twins', { version: 1 })
      .step('reserve', { execute: async () => ({ reservationId: 'r' }), compensate: async () => undefined })
      .remoteStep<{ chargeId: string }>('charge', {
        command: ({ stepKey }) => ({ eventType: 'billing.charge', payload: { stepKey } }),
        compensation: ({ executeStepKey }) => ({ eventType: 'billing.refund', payload: { executeStepKey } }),
        timeoutMs: 30_000,
        retry: { maxAttempts: 2, backoffMs: 1_000 },
        compensationRetry: { maxAttempts: 2, backoffMs: 1_000 },
      })
      .step('ship', {
        execute: async () => {
          throw new SagaStepRejectedError('no delivery');
        },
      })
      .build();
    // The charge: attempt 1 is silent (a timeout), attempt 2 replies. The refund, the same.
    billing.execute.push('silent', 'ok');
    billing.compensate.push('silent', 'ok');
    const replica = createReplica({
      pool: database.pool,
      clock,
      definitions: [definition],
      participants: billingParticipant(billing),
    });
    await replica.start(definition, 'twins', { orderId: '1' });
    await passes(replica, 6);
    clock.now = new Date(clock.now.getTime() + 30_001);
    await passes(replica, 3);
    clock.now = new Date(clock.now.getTime() + 2_000);
    await passes(replica, 10);
    expect((await instanceOf(replica, 'twins')).status).toBe(SAGA_STATUS.compensating);

    // compensating | the same generation | execute | the step is passed by attempt 2.
    expect(
      await replica.orchestrator.handleReply(
        sagaReplyOf(command('execute', 1), { ok: true, data: { chargeId: 'x' } }),
      ),
    ).toBe(SAGA_HANDLED.stale);
    expect(await lateReplies(replica, 'twins')).toEqual([]);

    await pump(clock, [replica]);
    expect((await instanceOf(replica, 'twins')).status).toBe(SAGA_STATUS.compensated);
    // compensated | the same generation | compensate | the refund is done by attempt 2.
    expect(await replica.orchestrator.handleReply(sagaReplyOf(command('compensate', 1), { ok: true }))).toBe(
      SAGA_HANDLED.stale,
    );
    expect(await lateReplies(replica, 'twins')).toEqual([]);
  });

  it('a finished saga: a success of a generation BEFORE a manual retry, the step is done by the generation after it: no entry', async () => {
    const definition = paymentSaga();
    billing.execute.push('silent', 'ok');
    const replica = createReplica({
      pool: database.pool,
      clock,
      definitions: [definition],
      participants: billingParticipant(billing),
    });
    await replica.start(definition, 'older', { orderId: '1' });
    await passes(replica, 6);
    // Stalled: the timer was not delivered, the due time passed long ago: a manual retry.
    clock.now = new Date(clock.now.getTime() + 10 * 60_000);
    await replica.admin.retry('older', 'DEAD resolved', { stalledForMs: 60_000 });
    await passes(replica, 10);
    expect((await instanceOf(replica, 'older')).status).toBe(SAGA_STATUS.completed);

    expect(await replica.orchestrator.handleReply(sagaReplyOf(command('execute', 1, 0), { ok: true }))).toBe(
      SAGA_HANDLED.stale,
    );
    expect(await lateReplies(replica, 'older')).toEqual([]);
  });

  it('an event stays an event: a success the saga did not account for (a rollback after a timeout): a late-reply entry', async () => {
    const definition = paymentSaga();
    billing.execute.push('silent', 'silent');
    const replica = createReplica({
      pool: database.pool,
      clock,
      definitions: [definition],
      participants: billingParticipant(billing),
    });
    await replica.start(definition, 'real', { orderId: '1' });
    await pump(clock, [replica]);
    expect((await instanceOf(replica, 'real')).status).toBe(SAGA_STATUS.compensated);

    expect(await replica.orchestrator.handleReply(sagaReplyOf(command('execute', 2), { ok: true }))).toBe(
      SAGA_HANDLED.stale,
    );
    expect(await lateReplies(replica, 'real')).toEqual(['late-reply:charge']);
  });

  it('a late COMPENSATION success of a step that was DONE (step-completed exists), for a stuck one: a late-reply entry', async () => {
    // The fact "the compensation is done" is step-compensated, not step-completed: a
    // step done successfully always has step-completed, and by it a late
    // refund of a stuck one would count as already accounted for: a manual refund would become the second one.
    const base = paymentSaga();
    const definition = {
      ...base,
      steps: base.steps.map((step) =>
        step.name === 'ship'
          ? {
              ...step,
              execute: async () => {
                throw new SagaStepRejectedError('shipping is impossible');
              },
            }
          : step,
      ),
    } as typeof base;
    billing.compensate.push('silent', 'silent');
    const replica = createReplica({
      pool: database.pool,
      clock,
      definitions: [definition],
      participants: billingParticipant(billing),
    });
    await replica.start(definition, 'done-then-stuck', { orderId: '1' });
    await pump(clock, [replica]);
    expect({
      status: (await instanceOf(replica, 'done-then-stuck')).status,
      journal: (await journalOf(replica, 'done-then-stuck')).filter((event) => event.endsWith(':charge')),
    }).toEqual({
      status: SAGA_STATUS.stuck,
      journal: [
        'step-dispatched:charge',
        'step-completed:charge',
        'step-dispatched:charge',
        'compensation-failed:charge',
        'step-dispatched:charge',
        'compensation-failed:charge',
      ],
    });

    expect(await replica.orchestrator.handleReply(sagaReplyOf(command('compensate', 2), { ok: true }))).toBe(
      SAGA_HANDLED.stale,
    );
    expect(await lateReplies(replica, 'done-then-stuck')).toEqual(['late-reply:charge']);
  });
});
