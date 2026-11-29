import type { OutboxDeliveryPort } from '@hoshinotatsuya/outbox';

import { SAGA_STATUS } from '../constants/saga-status.constant';
import { defineSaga } from '../definition/define-saga';
import { parseSagaCommand } from '../remote/parse-saga-command';
import { sagaReplyMessage } from '../remote/saga-reply-message';
import { sagaReplyOf } from '../remote/saga-reply-of';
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
  TEST_TABLES,
  type TestDatabase,
  truncateSagaSchema,
} from '../testing/saga-test-database';

/** Truncating a message in the middle of an emoji leaves a lone half of a surrogate pair. */
const CUT = 'input refusal 😀'.slice(0, -1);

/**
 * A failure with a cause that `String()` does not take, and a text with a lone surrogate:
 * the failure IS RECORDED by the same pass instead of being retried until DEAD (an instance forever
 * running), and a participant reply gets through instead of breaking its transaction with 22P02.
 */
describeDb('Failure text: unconvertible values and a lone surrogate', () => {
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

  const commandAttempts = async (): Promise<Array<{ status: string; attempts: number }>> =>
    (
      await database.pool.query<{ status: string; attempts: number }>(
        `SELECT status, attempts FROM ${TEST_TABLES.outbox} WHERE event_type = 'saga.command' ORDER BY created_at`,
      )
    ).rows;

  it.each([
    ['an object without a prototype', () => Object.create(null) as unknown],
    ['an Error with a lone surrogate', () => new Error(CUT)],
  ])('a local step threw %s: the failure is recorded on the first delivery', async (_name, thrown) => {
    const definition = defineSaga<{ n: number }>('odd-throw', { version: 1 })
      .step('a', {
        execute: async () => {
          throw thrown();
        },
        retry: { maxAttempts: 1 },
      })
      .build();
    const replica = createReplica({ pool: database.pool, clock, definitions: [definition] });
    await replica.start(definition, 'o-1', { n: 1 });
    await replica.relay.runOnce();

    expect(await journalOf(replica, 'o-1')).toEqual(['saga-started', 'step-failed:a', 'saga-compensated']);
    expect(await commandAttempts()).toEqual([{ status: 'published', attempts: 0 }]);
    const instance = await instanceOf(replica, 'o-1');
    expect({ status: instance.status, wellFormed: instance.failure?.isWellFormed() }).toEqual({
      status: SAGA_STATUS.compensated,
      wellFormed: true,
    });
  });

  it('the participant replies with a refusal with a lone surrogate in the text: the reply is recorded, the saga gets step-failed', async () => {
    const definition = defineSaga<{ n: number }>('odd-reply', { version: 1 })
      .remoteStep('charge', {
        command: () => ({ eventType: 'billing.charge', payload: {} }),
        timeoutMs: 60_000,
        retry: { maxAttempts: 1 },
      })
      .build();
    const participantErrors: string[] = [];
    const port =
      (replica: SagaReplica): OutboxDeliveryPort =>
      async (delivery) => {
        const { meta } = parseSagaCommand(delivery.payload);
        try {
          await replica.transaction((tx) =>
            replica.outbox.enqueue(
              tx,
              [sagaReplyMessage(sagaReplyOf(meta, { ok: false, error: new Error(CUT), retryable: false }))],
              clock.now,
            ),
          );
        } catch (error) {
          participantErrors.push(String((error as Error).message));
          throw error;
        }
      };
    const replica = createReplica({
      pool: database.pool,
      clock,
      definitions: [definition],
      participants: (self) => [['billing.charge', port(self)]],
    });
    await replica.start(definition, 'r-1', { n: 1 });
    await pump(clock, [replica]);

    expect(participantErrors).toEqual([]);
    expect(await journalOf(replica, 'r-1')).toEqual([
      'saga-started',
      'step-dispatched:charge',
      'step-failed:charge',
      'saga-compensated',
    ]);
    const instance = await instanceOf(replica, 'r-1');
    expect(instance.failure).toContain('input refusal �');
  });

  it('a local step returned a string with a lone surrogate: a step failure without retries, not 22P02 on the transition write until DEAD', async () => {
    const definition = defineSaga<{ n: number }>('odd-output', { version: 1 })
      .step('a', { execute: async () => ({ note: CUT }), retry: { maxAttempts: 3 } })
      .build();
    const replica = createReplica({ pool: database.pool, clock, definitions: [definition] });
    await replica.start(definition, 'u-1', { n: 1 });
    await replica.relay.runOnce();

    expect(await journalOf(replica, 'u-1')).toEqual(['saga-started', 'step-failed:a', 'saga-compensated']);
    expect(await commandAttempts()).toEqual([{ status: 'published', attempts: 0 }]);
  });
});
