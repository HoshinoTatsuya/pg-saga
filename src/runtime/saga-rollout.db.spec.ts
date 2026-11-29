import type { OutboxDeliveryPort } from '@hoshinotatsuya/outbox';

import { SAGA_STATUS } from '../constants/saga-status.constant';
import { defineSaga } from '../definition/define-saga';
import { SagaPayloadError } from '../errors/saga-payload.error';
import { parseSagaCommand } from '../remote/parse-saga-command';
import { sagaReplyOf } from '../remote/saga-reply-of';
import { parseSagaCommandV010, startAsV010 } from '../testing/legacy-v010';
import { createReplica, instanceOf, pump, START, type TestClock } from '../testing/saga-rig';
import {
  createSagaSchema,
  createTestDatabase,
  describeDb,
  TEST_TABLES,
  type TestDatabase,
  truncateSagaSchema,
} from '../testing/saga-test-database';
import { sagaMessageId } from './saga-message-id';

/**
 * The rollout order 0.1.0 → 0.2.0. A participant with the 0.1.0 parser accepts only
 * a format 1 step key: to instances started by 0.1.0 the 0.2.0 orchestrator sends
 * exactly that (and message ids of its format), so in-flight sagas finish in any
 * order. A 0.2.0 instance has a key with an incarnation, and the 0.1.0 parser rejects
 * EVERY one of its commands: that is why participants are updated BEFORE the orchestrator.
 */
describeDb('rollout: a participant on the 0.1.0 parser and a 0.2.0 orchestrator', () => {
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

  const definition = defineSaga<{ orderId: string }>('rollout', { version: 1 })
    .remoteStep<{ chargeId: string }>('charge', {
      command: ({ stepKey }) => ({ eventType: 'billing.charge', payload: { stepKey } }),
      compensation: ({ executeStepKey }) => ({ eventType: 'billing.refund', payload: { executeStepKey } }),
      timeoutMs: 60_000,
      retry: { maxAttempts: 1 },
    })
    .build();

  /** A 0.1.0 participant: parsing by its function, a reply to every command; a parse failure goes to `rejected`. */
  const legacyParticipant = (seen: string[], rejected: string[], answer: boolean) =>
    ((replica) => {
      const port: OutboxDeliveryPort = async (delivery) => {
        let meta: ReturnType<typeof parseSagaCommandV010>['meta'];
        try {
          ({ meta } = parseSagaCommandV010(delivery.payload));
        } catch (error) {
          rejected.push((error as Error).message);
          throw error;
        }
        seen.push(`${meta.phase} ${meta.stepKey}`);
        if (answer) {
          await replica.orchestrator.handleReply(
            sagaReplyOf(meta, { ok: true, data: meta.phase === 'execute' ? { chargeId: 'c' } : {} }),
          );
        }
      };
      return [
        ['billing.charge', port],
        ['billing.refund', port],
      ] as const;
    }) satisfies Parameters<typeof createReplica>[0]['participants'];

  it('a 0.1.0 instance: execution and compensation go with a format 1 key: the 0.1.0 participant parses them, the saga finishes', async () => {
    const seen: string[] = [];
    const rejected: string[] = [];
    const replica = createReplica({
      pool: database.pool,
      clock,
      definitions: [definition],
      participants: legacyParticipant(seen, rejected, true),
    });
    await startAsV010(replica, definition, 'old-done', { orderId: '1' });
    await pump(clock, [replica]);
    // The compensation: a cancellation after the command is sent: the participant gets a refund.
    const silent = createReplica({
      pool: database.pool,
      clock,
      definitions: [definition],
      participants: legacyParticipant(seen, rejected, false),
    });
    await startAsV010(silent, definition, 'old-cancel', { orderId: '2' });
    for (let pass = 0; pass < 4; pass += 1) {
      await silent.relay.runOnce();
    }
    await silent.transaction((tx) =>
      silent.orchestrator.cancel(tx, 'old-cancel', 'the customer changed their mind'),
    );
    for (let pass = 0; pass < 4; pass += 1) {
      await silent.relay.runOnce();
    }

    expect({
      rejected,
      seen,
      done: (await instanceOf(replica, 'old-done')).status,
      cancelled: (await instanceOf(replica, 'old-cancel')).status,
    }).toEqual({
      rejected: [],
      seen: [
        'execute old-done:execute:0',
        'execute old-cancel:execute:0',
        'compensate old-cancel:compensate:0',
      ],
      done: SAGA_STATUS.completed,
      // There is no reply to the refund (the participant is silent): the instance waits for it.
      cancelled: SAGA_STATUS.compensating,
    });
  });

  it('a 0.2.0 instance: the 0.1.0 parser rejects each of its commands, the 0.2.0 parser accepts them (participants before the orchestrator)', async () => {
    const seen: string[] = [];
    const rejected: string[] = [];
    const replica = createReplica({
      pool: database.pool,
      clock,
      definitions: [definition],
      participants: legacyParticipant(seen, rejected, true),
    });
    await replica.start(definition, 'new-1', { orderId: '1' });
    for (let pass = 0; pass < 4; pass += 1) {
      await replica.relay.runOnce();
    }
    const { rows } = await database.pool.query<{ payload: unknown }>(
      `SELECT payload FROM ${TEST_TABLES.outbox} WHERE event_type = 'billing.charge'`,
    );
    const instance = await instanceOf(replica, 'new-1');
    expect({
      seen,
      rejected: [...new Set(rejected)],
      status: instance.status,
      current: parseSagaCommand(rows[0]?.payload).meta.stepKey,
    }).toEqual({
      seen: [],
      rejected: [
        `pg-saga: command to a participant: stepKey does not match the address: new-1#${instance.incarnation}:execute:0`,
      ],
      status: SAGA_STATUS.running,
      current: `new-1#${instance.incarnation}:execute:0`,
    });
    expect(() => parseSagaCommandV010(rows[0]?.payload)).toThrow(SagaPayloadError);
  });

  /**
   * An old admin or CLI (0.1.0) retries a stuck 0.2.0 instance: it raises the
   * generation and writes a command with an id of its format (without an incarnation). The instance
   * will not accept this command (`stale`), but it will not stay silent either: a log line names the
   * reason. The counterpart is a stale command with a foreign attempt: an ordinary `stale`
   * without this line.
   */
  it('a manual retry command from the 0.1.0 admin to a 0.2.0 instance is stale with a warning; a foreign attempt, without it', async () => {
    const replica = createReplica({ pool: database.pool, clock, definitions: [definition] });
    await replica.start(definition, 'new-retry', { orderId: '1' });
    const instance = await instanceOf(replica, 'new-retry');
    // What SagaAdmin 0.1.0 writes: a new generation, attempt 1, an id of its format.
    await database.pool.query(
      `UPDATE ${TEST_TABLES.instances} SET generation = 1, attempt = 1 WHERE id = 'new-retry'`,
    );
    const address = {
      sagaId: 'new-retry',
      generation: 1,
      phase: 'execute',
      stepIndex: 0,
      attempt: 1,
    } as const;
    const legacy = { ...address, commandId: sagaMessageId.command({ ...address, incarnation: null }) };
    const otherAttempt = {
      ...address,
      attempt: 2,
      commandId: sagaMessageId.command({ ...address, attempt: 2, incarnation: instance.incarnation }),
    };

    const handled = {
      legacy: await replica.orchestrator.handle('saga.command', legacy),
      otherAttempt: await replica.orchestrator.handle('saga.command', otherAttempt),
    };
    expect({ handled, warnings: replica.sagaWarnings }).toEqual({
      handled: { legacy: 'stale', otherAttempt: 'stale' },
      warnings: [
        expect.stringContaining(`command ${legacy.commandId} with the address instance new-retry waits for`),
      ],
    });
  });
});
