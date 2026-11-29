import { types } from 'pg';

import { SAGA_STATUS } from '../constants/saga-status.constant';
import { SagaPayloadError } from '../errors/saga-payload.error';
import { createReplica, instanceOf, pump, START, type TestClock } from '../testing/saga-rig';
import {
  createSagaSchema,
  createTestDatabase,
  describeDb,
  type TestDatabase,
  truncateSagaSchema,
} from '../testing/saga-test-database';
import { newScript, orderSaga } from '../testing/test-sagas';

/**
 * The application has the right to override the GLOBAL timestamptz parser of the driver
 * (strings, luxon, dayjs): reading an instance and the journal does not depend on it.
 * Plus the data shape of a manual retry: a context patch is an object.
 */
describeDb('reading a saga with foreign driver parsers and the context patch shape', () => {
  let database: TestDatabase;
  let clock: TestClock;
  const original = types.getTypeParser(types.builtins.TIMESTAMPTZ);

  beforeAll(async () => {
    database = await createTestDatabase();
    await createSagaSchema(database.pool);
  });

  afterAll(async () => {
    types.setTypeParser(types.builtins.TIMESTAMPTZ, original);
    await database?.drop();
  });

  beforeEach(async () => {
    await truncateSagaSchema(database.pool);
    clock = { now: new Date(START) };
  });

  it.each([
    ['a string as is', (text: string) => text],
    [
      'a wrapper object with toJSON (like luxon/dayjs)',
      (text: string) => ({ iso: text, toJSON: () => text }),
    ],
  ])(
    'the global timestamptz parser: %s: the instance, the journal and the snapshot are read',
    async (_name, parser) => {
      const definition = orderSaga(newScript());
      const replica = createReplica({ pool: database.pool, clock, definitions: [definition] });
      await replica.start(definition, 'parsers', { orderId: '1' });
      types.setTypeParser(types.builtins.TIMESTAMPTZ, parser as never);
      try {
        const shown = await replica.admin.show('parsers');
        const stats = await replica.admin.stats(new Date(START.getTime() - 1));
        expect({
          createdAt: shown?.instance.createdAt.toISOString(),
          journalAt: shown?.journal.map((entry) => entry.at.toISOString()),
          oldest: stats[0]?.oldestActiveAgeMs,
        }).toEqual({ createdAt: START.toISOString(), journalAt: [START.toISOString()], oldest: 0 });
      } finally {
        types.setTypeParser(types.builtins.TIMESTAMPTZ, original);
      }
    },
  );

  it('retry with a context patch that is a Date (toJSON returns a string): refused before the write, not keys "0"…"23" in the context', async () => {
    const script = newScript();
    script.execute.set('charge', 'reject');
    script.compensate.set('reserve', 'always');
    const definition = orderSaga(script);
    const replica = createReplica({ pool: database.pool, clock, definitions: [definition] });
    await replica.start(definition, 'patch', { orderId: '1' });
    await pump(clock, [replica]);
    expect((await instanceOf(replica, 'patch')).status).toBe(SAGA_STATUS.stuck);
    const before = (await instanceOf(replica, 'patch')).context;

    await expect(
      replica.admin.retry('patch', 'n', { contextPatch: new Date('2026-11-01T00:00:00Z') as never }),
    ).rejects.toThrow(SagaPayloadError);
    expect((await instanceOf(replica, 'patch')).context).toEqual(before);
  });
});
