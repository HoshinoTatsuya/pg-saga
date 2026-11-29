import {
  OUTBOX_FAIRNESS,
  OUTBOX_ORDERING,
  type OutboxDeliveryPort,
  type OutboxFairness,
} from '@hoshinotatsuya/outbox';

import { SAGA_STATUS } from '../constants/saga-status.constant';
import { defineSaga } from '../definition/define-saga';
import { parseSagaCommand } from '../remote/parse-saga-command';
import { sagaReplyOf } from '../remote/saga-reply-of';
import { billingParticipant, newBillingScript } from '../testing/billing-participant';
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

/**
 * outbox `ordering: aggregate`: a command to a participant that is down (relay retries
 * until DEAD, a day) holds up neither the commands of the saga itself (compensations after
 * a timer and after a cancellation) nor the commands to OTHER participants of the same instance.
 * Among themselves the commands of one step (to one participant) go in order: a refund
 * does not overtake a charge.
 */
describeDb.each([
  ['claiming by created_at', undefined],
  // Fair claiming (round-robin between aggregate_type values) has no right to break the order inside an aggregate.
  ['fair claiming by aggregate_type', OUTBOX_FAIRNESS.aggregateType],
] as ReadonlyArray<readonly [string, OutboxFairness | undefined]>)(
  'SagaOrchestrator: FIFO per aggregate and commands to participants (%s)',
  (_label, fairness) => {
    const fifo = { ordering: OUTBOX_ORDERING.aggregate, ...(fairness === undefined ? {} : { fairness }) };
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

    /** reserve (local, with a compensation) → charge (remote, without retries). */
    const saga = (name: string, timeoutMs: number, refund: boolean) =>
      defineSaga<{ orderId: string }>(name, { version: 1 })
        .step('reserve', {
          execute: async (args) => {
            await recordEffect(args.tx, args.sagaId, 'reserve', 'execute', args.attempt);
          },
          compensate: (args) => recordEffect(args.tx, args.sagaId, 'reserve', 'compensate', args.attempt),
        })
        .remoteStep('charge', {
          command: ({ stepKey }) => ({ eventType: 'billing.charge', payload: { stepKey } }),
          ...(refund ? { compensation: () => ({ eventType: 'billing.refund', payload: {} }) } : {}),
          timeoutMs,
          retry: { maxAttempts: 1 },
        })
        .build();

    /** The participant is down: every delivery fails (the relay retries with a 1-5 s pause). */
    const down: OutboxDeliveryPort = async () => {
      throw new Error('billing is down');
    };

    /** Second by second: whatever is due gets delivered. */
    const seconds = async (replica: SagaReplica, count: number): Promise<void> => {
      for (let second = 0; second < count; second += 1) {
        for (let pass = 0; pass < 4; pass += 1) {
          await replica.relay.runOnce();
        }
        clock.now = new Date(clock.now.getTime() + 1_000);
      }
    };

    it('the claiming mode of the suite really is the one named (otherwise the variant would check nothing)', () => {
      const replica = createReplica({ pool: database.pool, clock, definitions: [], ...fifo });
      expect({ ordering: replica.outbox.config.ordering, fairness: replica.outbox.config.fairness }).toEqual({
        ordering: OUTBOX_ORDERING.aggregate,
        fairness: fairness ?? null,
      });
    });

    it('a reply timer for a participant that is down: compensations right after the timer, not after the DEAD of the participant command', async () => {
      const definition = saga('fifo-timer', 2_000, false);
      const replica = createReplica({
        pool: database.pool,
        clock,
        definitions: [definition],
        ...fifo,
        participants: () => [['billing.charge', down]],
      });
      await replica.start(definition, 'f-timer', { orderId: '1' });
      await seconds(replica, 30);

      const shown = await replica.admin.show('f-timer');
      const at = (event: string, step: string): number[] =>
        (shown?.journal ?? [])
          .filter((entry) => entry.event === event && entry.step === step)
          .map((entry) => entry.at.getTime() - START.getTime());
      const [timedOut] = at('step-timed-out', 'charge');
      const [compensated] = at('step-compensated', 'reserve');
      expect({
        status: shown?.instance.status,
        effects: await effectsOf(database.pool, 'f-timer'),
        // The compensation is in the same "second" as the timer: the saga command does not wait behind
        // the participant command that the relay is still retrying.
        delayMs: (compensated ?? Number.NaN) - (timedOut ?? Number.NaN),
      }).toEqual({
        status: SAGA_STATUS.compensated,
        effects: ['reserve:execute', 'reserve:compensate'],
        delayMs: 0,
      });
      // The sample did not degenerate: the command to the participant is on retries all this time.
      const { rows } = await database.pool.query<{ status: string; attempts: number }>(
        `SELECT status, attempts FROM ${TEST_TABLES.outbox} WHERE event_type = 'billing.charge'`,
      );
      expect(rows.map((row) => ({ status: row.status, retried: row.attempts > 3 }))).toEqual([
        { status: 'pending', retried: true },
      ]);
    });

    it('cancel with a participant that is down: compensations at once, without moving the clock', async () => {
      const definition = saga('fifo-cancel', 3_600_000, false);
      const replica = createReplica({
        pool: database.pool,
        clock,
        definitions: [definition],
        ...fifo,
        participants: () => [['billing.charge', down]],
      });
      await replica.start(definition, 'f-cancel', { orderId: '1' });
      for (let pass = 0; pass < 5; pass += 1) {
        await replica.relay.runOnce();
      }
      expect(await journalOf(replica, 'f-cancel')).toContain('step-dispatched:charge');
      await replica.transaction((tx) =>
        replica.orchestrator.cancel(tx, 'f-cancel', 'the customer changed their mind'),
      );
      for (let pass = 0; pass < 5; pass += 1) {
        await replica.relay.runOnce();
      }

      expect({
        status: (await instanceOf(replica, 'f-cancel')).status,
        effects: await effectsOf(database.pool, 'f-cancel'),
      }).toEqual({ status: SAGA_STATUS.compensated, effects: ['reserve:execute', 'reserve:compensate'] });
    });

    it('commands to the participants of one instance go in order: a refund after a cancellation does not overtake a waiting charge', async () => {
      const definition = saga('fifo-order', 3_600_000, true);
      const phases: string[] = [];
      let failures = 3;
      const port: OutboxDeliveryPort = async (delivery) => {
        const { meta } = parseSagaCommand(delivery.payload);
        if (meta.phase === 'execute' && failures > 0) {
          failures -= 1;
          throw new Error('billing is down');
        }
        phases.push(meta.phase);
      };
      const replica = createReplica({
        pool: database.pool,
        clock,
        definitions: [definition],
        ...fifo,
        participants: () => [
          ['billing.charge', port],
          ['billing.refund', port],
        ],
      });
      await replica.start(definition, 'f-order', { orderId: '1' });
      for (let pass = 0; pass < 5; pass += 1) {
        await replica.relay.runOnce();
      }
      await replica.transaction((tx) =>
        replica.orchestrator.cancel(tx, 'f-order', 'the customer changed their mind'),
      );
      await seconds(replica, 30);

      expect({ phases, failures }).toEqual({ phases: ['execute', 'compensate'], failures: 0 });
    });

    it('a charge sent from a replica whose clock is 5 min ahead is not delivered yet: a refund from a replica with a correct clock does not overtake it', async () => {
      // The outbox FIFO orders an aggregate by (created_at, id): a refund written
      // by a lagging clock earlier than the charge would get ahead of it in the queue.
      const definition = saga('fifo-skew', 3_600_000, true);
      const phases: string[] = [];
      let failures = 3;
      const port: OutboxDeliveryPort = async (delivery) => {
        const { meta } = parseSagaCommand(delivery.payload);
        if (meta.phase === 'execute' && failures > 0) {
          failures -= 1;
          throw new Error('billing is down');
        }
        phases.push(meta.phase);
      };
      const participants = (): ReadonlyArray<readonly [string, OutboxDeliveryPort]> => [
        ['billing.charge', port],
        ['billing.refund', port],
      ];
      const fastClock: TestClock = { now: new Date(START.getTime() + 5 * 60_000) };
      const fast = createReplica({
        pool: database.pool,
        clock: fastClock,
        definitions: [definition],
        ...fifo,
        participants,
      });
      const slow = createReplica({
        pool: database.pool,
        clock,
        definitions: [definition],
        ...fifo,
        participants,
      });
      await slow.start(definition, 'f-skew', { orderId: '1' });
      // reserve is the correct replica; the charge command is written by the replica with its clock ahead.
      await slow.relay.runOnce();
      await fast.relay.runOnce();
      expect(await journalOf(slow, 'f-skew')).toContain('step-dispatched:charge');
      await slow.transaction((tx) =>
        slow.orchestrator.cancel(tx, 'f-skew', 'the customer changed their mind'),
      );
      // From here only the correct replica delivers: its clock goes up to +10 min.
      for (let step = 0; step < 40; step += 1) {
        for (let pass = 0; pass < 4; pass += 1) {
          await slow.relay.runOnce();
        }
        clock.now = new Date(clock.now.getTime() + 15_000);
      }

      // The participant does not reply: the instance waits for the reply to the refund (compensating).
      expect({ phases, failures, status: (await instanceOf(slow, 'f-skew')).status }).toEqual({
        phases: ['execute', 'compensate'],
        failures: 0,
        status: SAGA_STATUS.compensating,
      });
    });

    it('a charge and a refund written in the same millisecond (a frozen clock): the refund goes strictly after, the id does not decide the order', async () => {
      const definition = saga('fifo-same-ms', 3_600_000, true);
      const replica = createReplica({
        pool: database.pool,
        clock,
        definitions: [definition],
        ...fifo,
        participants: () => [
          ['billing.charge', down],
          ['billing.refund', down],
        ],
      });
      await replica.start(definition, 'f-same', { orderId: '1' });
      for (let pass = 0; pass < 5; pass += 1) {
        await replica.relay.runOnce();
      }
      await replica.transaction((tx) =>
        replica.orchestrator.cancel(tx, 'f-same', 'the customer changed their mind'),
      );
      for (let pass = 0; pass < 5; pass += 1) {
        await replica.relay.runOnce();
      }
      const { rows } = await database.pool.query<{ event_type: string; created_ms: number }>(
        `SELECT event_type, (EXTRACT(EPOCH FROM created_at) * 1000)::float8 - $1::float8 AS created_ms
         FROM ${TEST_TABLES.outbox} WHERE event_type IN ('billing.charge', 'billing.refund')
        ORDER BY created_at, id`,
        [START.getTime()],
      );
      // The clock did not move: the charge is at START, the refund a millisecond later.
      expect(rows).toEqual([
        { event_type: 'billing.charge', created_ms: 0 },
        { event_type: 'billing.refund', created_ms: 1 },
      ]);
    });

    it('two participants: B being down (a step without a compensation) does not hold up the compensation at a LIVE A: the saga is compensated right after the timer of B', async () => {
      const definition = defineSaga<{ orderId: string }>('fifo-two', { version: 1 })
        .remoteStep<{ reservationId: string }>('reserve', {
          command: ({ stepKey }) => ({ eventType: 'inventory.reserve', payload: { stepKey } }),
          compensation: ({ executeStepKey }) => ({
            eventType: 'inventory.release',
            payload: { executeStepKey },
          }),
          timeoutMs: 2_000,
          retry: { maxAttempts: 1 },
          compensationRetry: { maxAttempts: 3, backoffMs: 1_000, maxBackoffMs: 2_000 },
        })
        // "Notify": there is no compensation, the participant is down.
        .remoteStep('notify', {
          command: ({ stepKey }) => ({ eventType: 'mailer.notify', payload: { stepKey } }),
          timeoutMs: 2_000,
          retry: { maxAttempts: 1 },
        })
        .build();
      const inventory: string[] = [];
      const replica = createReplica({
        pool: database.pool,
        clock,
        definitions: [definition],
        ...fifo,
        participants: (r) => {
          const live: OutboxDeliveryPort = async (delivery) => {
            const { meta } = parseSagaCommand(delivery.payload);
            inventory.push(meta.phase);
            await r.orchestrator.handleReply(
              sagaReplyOf(meta, { ok: true, data: meta.phase === 'execute' ? { reservationId: 'R1' } : {} }),
            );
          };
          return [
            ['inventory.reserve', live],
            ['inventory.release', live],
            ['mailer.notify', down],
          ];
        },
      });
      await replica.start(definition, 'f-two', { orderId: '1' });
      await seconds(replica, 30);

      const shown = await replica.admin.show('f-two');
      const at = (event: string, step: string): number[] =>
        (shown?.journal ?? [])
          .filter((entry) => entry.event === event && entry.step === step)
          .map((entry) => entry.at.getTime() - START.getTime());
      expect({
        status: shown?.instance.status,
        inventory,
        compensationFailures: at('compensation-failed', 'reserve').length,
        // The compensation of A is in the same "second" as the timer of B.
        delayMs:
          (at('step-compensated', 'reserve')[0] ?? Number.NaN) -
          (at('step-timed-out', 'notify')[0] ?? Number.NaN),
      }).toEqual({
        status: SAGA_STATUS.compensated,
        inventory: ['execute', 'compensate'],
        compensationFailures: 0,
        delayMs: 0,
      });
      // The sample did not degenerate: the command to B, which is down, is on retries all this time, in
      // its own aggregate, not in the aggregate of the commands of A.
      const { rows } = await database.pool.query<{
        event_type: string;
        aggregate_type: string;
        retried: boolean;
      }>(
        `SELECT DISTINCT event_type, aggregate_type, (status = 'pending' AND attempts > 3) AS retried
         FROM ${TEST_TABLES.outbox} WHERE event_type IN ('inventory.reserve', 'inventory.release', 'mailer.notify')
        ORDER BY 1`,
      );
      expect(rows).toEqual([
        { event_type: 'inventory.release', aggregate_type: 'saga-remote:0', retried: false },
        { event_type: 'inventory.reserve', aggregate_type: 'saga-remote:0', retried: false },
        { event_type: 'mailer.notify', aggregate_type: 'saga-remote:1', retried: true },
      ]);
    });

    it('an own aggregateType "saga" of a command to a participant: a final step refusal (it would hold up the saga own commands)', async () => {
      const definition = defineSaga<{ orderId: string }>('fifo-own-saga', { version: 1 })
        .step('reserve', {
          execute: async (args) => {
            await recordEffect(args.tx, args.sagaId, 'reserve', 'execute', args.attempt);
          },
          compensate: (args) => recordEffect(args.tx, args.sagaId, 'reserve', 'compensate', args.attempt),
        })
        .remoteStep('charge', {
          command: () => ({ eventType: 'billing.charge', payload: {}, aggregateType: 'saga' }),
          timeoutMs: 60_000,
        })
        .build();
      const replica = createReplica({ pool: database.pool, clock, definitions: [definition] });
      await replica.start(definition, 'f-own', { orderId: '1' });
      await pump(clock, [replica]);
      expect({
        status: (await instanceOf(replica, 'f-own')).status,
        effects: await effectsOf(database.pool, 'f-own'),
        journal: (await journalOf(replica, 'f-own')).filter((event) => event.startsWith('step-failed')),
      }).toEqual({
        status: SAGA_STATUS.compensated,
        effects: ['reserve:execute', 'reserve:compensate'],
        journal: ['step-failed:charge'],
      });
    });

    it('counterpart: an own participant aggregateType (not "saga") is accepted, the command is in it', async () => {
      const billing = newBillingScript();
      const definition = defineSaga<{ orderId: string }>('fifo-own-type', { version: 1 })
        .remoteStep('charge', {
          command: () => ({ eventType: 'billing.charge', payload: {}, aggregateType: 'billing' }),
          timeoutMs: 60_000,
        })
        .build();
      const replica = createReplica({
        pool: database.pool,
        clock,
        definitions: [definition],
        ...fifo,
        participants: billingParticipant(billing),
      });
      await replica.start(definition, 'f-type', { orderId: '1' });
      await pump(clock, [replica]);
      const { rows } = await database.pool.query<{ aggregate_type: string; aggregate_id: string }>(
        `SELECT aggregate_type, aggregate_id FROM ${TEST_TABLES.outbox} WHERE event_type = 'billing.charge'`,
      );
      expect({ status: (await instanceOf(replica, 'f-type')).status, rows }).toEqual({
        status: SAGA_STATUS.completed,
        rows: [{ aggregate_type: 'billing', aggregate_id: 'f-type' }],
      });
    });

    it('the aggregate of every kind of saga message: a command, a deferred command, a timer, a command to a participant, a reply', async () => {
      const billing = newBillingScript();
      billing.execute.push('fail');
      const definition = defineSaga<{ orderId: string }>('fifo-kinds', { version: 1 })
        .step('reserve', { execute: async () => ({ r: 1 }) })
        .remoteStep('charge', {
          command: () => ({ eventType: 'billing.charge', payload: {} }),
          timeoutMs: 60_000,
          retry: { maxAttempts: 2, backoffMs: 1_000 },
        })
        .build();
      const replica = createReplica({
        pool: database.pool,
        clock,
        definitions: [definition],
        ...fifo,
        participants: billingParticipant(billing),
      });
      await replica.start(definition, 'f-kinds', { orderId: '1' });
      await pump(clock, [replica]);
      expect((await instanceOf(replica, 'f-kinds')).status).toBe(SAGA_STATUS.completed);

      const { rows } = await database.pool.query<{ kind: string; aggregate_type: string; own: boolean }>(
        `SELECT DISTINCT CASE WHEN event_type = 'saga.command' AND next_attempt_at > created_at THEN 'deferred'
                            ELSE event_type END AS kind,
                       aggregate_type, aggregate_id = id::text AS own
         FROM ${TEST_TABLES.outbox} ORDER BY 1, 2`,
      );
      expect(rows).toEqual([
        { kind: 'billing.charge', aggregate_type: 'saga-remote:1', own: false },
        { kind: 'deferred', aggregate_type: 'saga-deferred', own: true },
        { kind: 'saga.command', aggregate_type: 'saga', own: false },
        { kind: 'saga.reply', aggregate_type: 'saga-reply', own: true },
        { kind: 'saga.timer', aggregate_type: 'saga-timer', own: true },
      ]);
    });
  },
);
