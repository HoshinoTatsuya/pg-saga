import { runInNewContext } from 'node:vm';

import { SagaAdmin } from '../admin/saga-admin';
import { defineSaga } from '../definition/define-saga';
import { SagaConfigError } from '../errors/saga-config.error';
import { SagaPayloadError } from '../errors/saga-payload.error';
import { parseSagaCommand } from '../remote/parse-saga-command';
import { decodeTimestamp } from '../store/decode-timestamp';
import type { SagaOrchestratorDeps } from '../types/saga-orchestrator-deps.type';
import { sagaBackoffMs } from './saga-backoff-ms';
import { sagaEnqueueRejected } from './saga-enqueue-rejected';
import { sagaFencedTransaction } from './saga-fenced-transaction';
import { SagaOrchestrator } from './saga-orchestrator';
import { sagaOutput } from './saga-output';

/** A database that must not be touched: the check must refuse BEFORE the query. */
const untouchable = {
  execute: async () => {
    throw new Error('a query before the input check');
  },
  rollback: () => {
    throw new Error('rollback');
  },
};

const definition = defineSaga<{ n: number }>('inputs', { version: 1 })
  .step('a', { execute: async () => ({}) })
  .build();

const orchestrator = (): SagaOrchestrator =>
  new SagaOrchestrator({
    db: {},
    outbox: { enqueue: async () => undefined, config: { deliveryTimeoutMs: 20_000, coalescing: null } },
    inbox: { once: async () => ({ processed: false }) },
    tables: { instances: 'i', journal: 'j' },
    transaction: async () => {
      throw new Error('there are no transactions in this spec');
    },
  } as unknown as SagaOrchestratorDeps).register(definition);

const admin = (): SagaAdmin =>
  new SagaAdmin({
    db: untouchable,
    transaction: async () => {
      throw new Error('a transaction before the input check');
    },
    outbox: { enqueue: async () => undefined } as never,
    tables: { instances: 'i', journal: 'j' },
    commandEventType: 'saga.command',
  });

const META = {
  commandId: '00000000-0000-4000-8000-000000000000',
  sagaId: 's',
  saga: 'order',
  step: 'a',
  generation: 0,
  phase: 'execute',
  stepIndex: 0,
  attempt: 1,
  stepKey: 's:execute:0',
};

describe('the caller input: refused with the field name before the write (S1.4, S1.6)', () => {
  it.each([
    ['an id with NUL', { id: 'a\u0000b', input: { n: 1 } }, undefined],
    ['an id with a lone surrogate', { id: 'a\ud800', input: { n: 1 } }, undefined],
    ['the input is null', { id: 'a', input: null }, undefined],
    ['the input is an array', { id: 'a', input: [1] }, undefined],
    ['the start moment is an Invalid Date', { id: 'a', input: { n: 1 } }, new Date(Number.NaN)],
  ] as const)('start: %s — SagaConfigError', async (_name, args, now) => {
    await expect(
      orchestrator().start(untouchable as never, definition, args as never, now as never),
    ).rejects.toBeInstanceOf(SagaConfigError);
  });

  it('cancel: a cancellation moment that is an Invalid Date or not a Date: SagaConfigError before the row lock', async () => {
    for (const at of [new Date(Number.NaN), '2026-11-01' as never]) {
      await expect(orchestrator().cancel(untouchable as never, 'a', 'a reason', at)).rejects.toBeInstanceOf(
        SagaConfigError,
      );
    }
  });

  it('SagaAdmin: prune with an Invalid Date and above the batch ceiling, list with an Invalid Date, an empty patch: refused before the query', async () => {
    await expect(admin().prune(new Date(Number.NaN))).rejects.toBeInstanceOf(SagaConfigError);
    await expect(admin().prune(new Date(), 10_001)).rejects.toBeInstanceOf(SagaConfigError);
    await expect(admin().list({ updatedBefore: new Date(Number.NaN) })).rejects.toBeInstanceOf(
      SagaConfigError,
    );
    for (const [contextPatch, kind] of [
      [{}, SagaConfigError],
      [null, SagaConfigError],
      [[1], SagaPayloadError],
      ['x', SagaPayloadError],
    ] as const) {
      await expect(admin().retry('a', null, { contextPatch: contextPatch as never })).rejects.toBeInstanceOf(
        kind,
      );
    }
  });

  it('a Date from another realm (vm) is accepted as a moment', async () => {
    const foreign = runInNewContext('new Date("2026-11-01T00:00:00Z")') as Date;
    expect(foreign instanceof Date).toBe(false);
    // The refusal now comes from the database (it must not be touched), not from the moment check.
    await expect(admin().prune(foreign)).rejects.toThrow('a query before the input check');
  });
});

describe('small gaps in the checks', () => {
  it('S3.1: RegExp, buffers, typed arrays, WeakRef: a step failure, not a silent {} or keys "0"…', () => {
    for (const bad of [
      { re: /x/ },
      { buffer: new ArrayBuffer(2) },
      { shared: new SharedArrayBuffer(2) },
      { bytes: new Uint8Array([1, 2]) },
      { view: new DataView(new ArrayBuffer(2)) },
      { ref: new WeakRef({}) },
    ]) {
      expect(() => sagaOutput('step', bad)).toThrow(SagaPayloadError);
    }
    // The counterpart: a Buffer carries its own toJSON ({ type, data }): the data is not lost.
    expect(sagaOutput('step', { b: Buffer.from([1]) })).toEqual({ b: { type: 'Buffer', data: [1] } });
  });

  it('S6.3: a repeated step name in a definition past the builder: register refuses', () => {
    const [step] = definition.steps;
    const twice = { ...definition, name: 'twice', steps: [step, step] };
    expect(() => orchestrator().register(twice as never)).toThrow(/the step name is repeated/);
  });

  it('S6.7: the randomness source returned NaN or Infinity: the pause is from the middle, not NaN', () => {
    const retry = { maxAttempts: 3, backoffMs: 100, maxBackoffMs: 1_000 };
    expect(
      [Number.NaN, Number.POSITIVE_INFINITY, Number.NEGATIVE_INFINITY].map((v) =>
        sagaBackoffMs(retry, 1, () => v),
      ),
    ).toEqual([75, 75, 75]);
  });

  it('S6.9: a saga version in a command to a participant above int4: a parse failure', () => {
    expect(() => parseSagaCommand({ sagaCommand: { ...META, version: 2 ** 31 }, data: {} })).toThrow(
      SagaPayloadError,
    );
    expect(() =>
      parseSagaCommand({ sagaCommand: { ...META, version: 2 ** 31 - 1 }, data: {} }),
    ).not.toThrow();
    expect(() => parseSagaCommand([{ sagaCommand: META }])).toThrow(/no sagaCommand/);
  });

  it('S6.5: an outbox event check wrapped in cause, and one from another realm: a deterministic failure', () => {
    const validation = new RangeError('outbox: payload larger than maxPayloadBytes');
    expect(sagaEnqueueRejected(new Error('an own wrapper', { cause: validation }))).toBe(true);
    const foreign = runInNewContext('new TypeError("outbox.enqueue: NUL in payload")') as unknown;
    expect(foreign instanceof TypeError).toBe(false);
    expect(sagaEnqueueRejected(foreign)).toBe(true);
    // The counterpart: a database failure next to it: the delivery will retry.
    const withDatabase = Object.assign(new Error('database failure', { cause: validation }), {
      name: 'OutboxDatabaseError',
    });
    expect(sagaEnqueueRejected(withDatabase)).toBe(false);
    expect(sagaEnqueueRejected(new Error('wrapper', { cause: new TypeError('Cannot read x') }))).toBe(false);
  });

  it('S6.4: a transaction with private fields (#x): getters and methods work through the fence', async () => {
    class OwnTransaction {
      #rows = ['r'];

      get size(): number {
        return this.#rows.length;
      }

      async execute(): Promise<{ rows: string[] }> {
        return { rows: this.#rows };
      }

      rollback(): never {
        throw new Error('rollback');
      }
    }
    const fence = sagaFencedTransaction(new OwnTransaction(), 'a');
    expect(fence.tx.size).toBe(1);
    expect(await fence.tx.execute()).toEqual({ rows: ['r'] });
    fence.close();
    expect(() => fence.tx.size).toThrow(/after its end/);
  });

  it('S3.3: an Invalid Date from another realm: a clear refusal; a correct date from there is parsed', () => {
    const invalid = runInNewContext('new Date(NaN)') as unknown;
    expect(() => decodeTimestamp(invalid)).toThrow(
      /the time from the database could not be parsed: Invalid Date/,
    );
    const valid = runInNewContext('new Date("2026-11-01T12:00:00.000Z")') as unknown;
    expect(decodeTimestamp(valid).toISOString()).toBe('2026-11-01T12:00:00.000Z');
  });
});
