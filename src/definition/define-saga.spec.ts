import { SAGA_DEFAULTS } from '../constants/saga-defaults.constant';
import { SagaConfigError } from '../errors/saga-config.error';
import { defineSaga } from './define-saga';

const noop = async (): Promise<void> => undefined;

describe('defineSaga', () => {
  it('steps in order, the default and an own retry, timeouts; the builder is immutable', () => {
    const base = defineSaga<{ id: string }>('order', { version: 3 }).step('a', { execute: noop });
    const one = base.step('b', { execute: noop, retry: { maxAttempts: 7 }, timeoutMs: 50 }).build();
    const other = base
      .remoteStep('c', { command: () => ({ eventType: 'x', payload: 1 }), timeoutMs: 10 })
      .build();

    expect(one.steps.map((step) => [step.name, step.kind, step.timeoutMs, step.retry.maxAttempts])).toEqual([
      // Without its own ceiling, the default ceiling (less than the relay delivery), not "no ceiling".
      ['a', 'local', SAGA_DEFAULTS.localStepTimeoutMs, SAGA_DEFAULTS.stepRetry.maxAttempts],
      ['b', 'local', 50, 7],
    ]);
    expect(other.steps.map((step) => step.name)).toEqual(['a', 'c']);
    expect(one.steps[0]?.compensationRetry).toEqual(SAGA_DEFAULTS.compensationRetry);
    expect({ name: one.name, version: one.version, frozen: Object.isFrozen(one.steps) }).toEqual({
      name: 'order',
      version: 3,
      frozen: true,
    });
  });

  it('a step changes the type of a context field: the next step sees the NEW type (not never)', async () => {
    // Checked by compilation: with the intersection `Ctx & Out` the context here
    // collapsed to never, and `context.status` did not compile.
    const seen: string[] = [];
    const saga = defineSaga<{ status: 'new'; amount: number | string }>('typed', { version: 1 })
      .step('pay', { execute: async () => ({ status: 'paid' as const, amount: 5 }) })
      .step('ship', {
        execute: async ({ context }) => {
          const status: 'paid' = context.status;
          const amount: number = context.amount;
          seen.push(`${status}:${amount}`);
        },
      })
      .build();
    expect(saga.steps.map((step) => step.name)).toEqual(['pay', 'ship']);
    await saga.steps[1]?.execute?.({ context: { status: 'paid', amount: 5 } } as never);
    expect(seen).toEqual(['paid:5']);
  });

  it.each([
    ['an empty saga name', () => defineSaga('', { version: 1 })],
    ['version 0', () => defineSaga('s', { version: 0 })],
    ['a fractional version', () => defineSaga('s', { version: 1.5 })],
    ['no steps', () => defineSaga('s', { version: 1 }).build()],
    [
      'a repeated step name',
      () => defineSaga('s', { version: 1 }).step('a', { execute: noop }).step('a', { execute: noop }),
    ],
    ['no execute', () => defineSaga('s', { version: 1 }).step('a', {} as never)],
    [
      'remoteStep without timeoutMs',
      () =>
        defineSaga('s', { version: 1 }).remoteStep('a', {
          command: () => ({ eventType: 'x', payload: 1 }),
        } as never),
    ],
    [
      'maxAttempts 0',
      () => defineSaga('s', { version: 1 }).step('a', { execute: noop, retry: { maxAttempts: 0 } }),
    ],
    [
      'a pause cap less than the base',
      () =>
        defineSaga('s', { version: 1 }).step('a', {
          execute: noop,
          retry: { backoffMs: 10, maxBackoffMs: 5 },
        }),
    ],
    [
      'a step name longer than 64',
      () => defineSaga('s', { version: 1 }).step('x'.repeat(65), { execute: noop }),
    ],
    // Names go into jsonb (steps) and text: jsonb rejects a lone surrogate (22P02
    // on start in the caller's transaction), and the driver replaces it with U+FFFD in text.
    [
      'a lone surrogate in a step name',
      () => defineSaga('s', { version: 1 }).step('a\ud800', { execute: noop }),
    ],
    ['a lone surrogate in a saga name', () => defineSaga('s\udc00', { version: 1 })],
  ])('%s: refused at definition', (_label, build) => {
    expect(build).toThrow(SagaConfigError);
  });

  it('types: the next step sees the output of the previous ones, a foreign field does not compile', () => {
    const saga = defineSaga<{ orderId: string }>('typed', { version: 1 })
      .step('reserve', { execute: async () => ({ reservationId: 'r' }) })
      .remoteStep<{ chargeId: string }>('charge', {
        command: ({ context }) => ({ eventType: 'charge', payload: context.reservationId }),
        compensation: ({ context }) => ({ eventType: 'refund', payload: context.chargeId ?? null }),
        timeoutMs: 1,
      })
      .step('ship', {
        execute: async ({ context }) => {
          const ids: string[] = [context.orderId, context.reservationId, context.chargeId];
          // @ts-expect-error: a field no step provides is not in the context
          const missing: string = context.trackingId;
          return { shipped: ids.join(':') + String(missing) };
        },
        compensate: async ({ context }) => {
          const shipped: string = context.shipped;
          expect(shipped).toBeDefined();
        },
      })
      .build();

    expect(saga.steps.map((step) => step.name)).toEqual(['reserve', 'charge', 'ship']);
  });
});
