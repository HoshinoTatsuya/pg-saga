import { defineSaga } from '../definition/define-saga';
import { SagaConfigError } from '../errors/saga-config.error';
import { SagaDefinitionUnavailableError } from '../errors/saga-definition-unavailable.error';
import type { SagaOrchestratorDeps } from '../types/saga-orchestrator-deps.type';
import { SagaOrchestrator } from './saga-orchestrator';
import { sagaTransactionRunner } from './saga-transaction-runner';

const noop = async (): Promise<void> => undefined;

/** A setting without a database: the dependencies are stubs, there are no transactions here. */
const orchestrator = (
  config: Record<string, unknown> | null = { deliveryTimeoutMs: 20_000, coalescing: null },
  extra: Partial<SagaOrchestratorDeps> = {},
): SagaOrchestrator =>
  new SagaOrchestrator({
    db: {},
    outbox: { enqueue: async () => undefined, ...(config === null ? {} : { config }) },
    inbox: { once: async () => ({ processed: false }) },
    tables: { instances: 'i', journal: 'j' },
    transaction: async () => {
      throw new Error('there are no transactions in this spec');
    },
    ...extra,
  } as unknown as SagaOrchestratorDeps);

const sagaWith = (timeoutMs?: number) =>
  defineSaga<{ id: string }>('slow', { version: 1 })
    .step('a', { execute: noop, ...(timeoutMs === undefined ? {} : { timeoutMs }) })
    .build();

const remoteSaga = () =>
  defineSaga<{ id: string }>('remote', { version: 1 })
    .remoteStep('charge', { command: () => ({ eventType: 'billing.charge', payload: {} }), timeoutMs: 1_000 })
    .build();

describe('SagaOrchestrator.register: a definition past the builder', () => {
  it('an empty saga and a step name longer than 64 characters: refused at startup, not in the middle of a transition', () => {
    expect(() => orchestrator().register({ name: 'raw', version: 1, steps: [] } as never)).toThrow(
      SagaConfigError,
    );
    const longStep = { ...sagaWith(), steps: [{ ...sagaWith().steps[0], name: 'x'.repeat(65) }] };
    expect(() => orchestrator().register(longStep as never)).toThrow(SagaConfigError);
  });

  it.each([
    ['a remote step without command', { command: null }],
    ['a remote step without timeoutMs', { timeoutMs: null }],
    ['a remote step with timeoutMs 0', { timeoutMs: 0 }],
    ['a remote step with a local compensate', { compensate: noop }],
    ['an unknown step kind', { kind: 'other' }],
    ['a retry without maxAttempts', { retry: { backoffMs: 1, maxBackoffMs: 1 } }],
    [
      'a compensation pause cap less than the base',
      { compensationRetry: { maxAttempts: 1, backoffMs: 10, maxBackoffMs: 1 } },
    ],
  ])('%s: register refuses, not a failure in the middle of a delivery until DEAD', (_name, patch) => {
    const base = remoteSaga();
    const broken = { ...base, steps: [{ ...base.steps[0], ...patch }] };
    expect(() => orchestrator().register(broken as never)).toThrow(SagaConfigError);
  });

  it('counterparts: a builder definition (local and remote) is accepted', () => {
    expect(() => orchestrator().register(remoteSaga()).register(sagaWith())).not.toThrow();
    const local = sagaWith();
    expect(() =>
      orchestrator().register({ ...local, steps: [{ ...local.steps[0], timeoutMs: null }] } as never),
    ).not.toThrow();
    const missing = { ...local, steps: [{ ...local.steps[0], execute: null }] };
    expect(() => orchestrator().register(missing as never)).toThrow(SagaConfigError);
  });
});

describe('SagaOrchestrator: the relay delivery ceiling comes from the outbox store settings', () => {
  it('a step together with the row wait (5 s) and ROLLBACK (2 s) no shorter than the outbox ceiling: register refuses', () => {
    expect(() => orchestrator({ deliveryTimeoutMs: 20_000 }).register(sagaWith(13_000))).toThrow(
      /row wait 5000 ms \+ ROLLBACK 2000 ms is not less than the relay delivery ceiling 20000/,
    );
    expect(() => orchestrator({ deliveryTimeoutMs: 20_000 }).register(sagaWith(12_999))).not.toThrow();
    // The default step fits into the default outbox ceiling.
    expect(() => orchestrator({ deliveryTimeoutMs: 20_000 }).register(sagaWith())).not.toThrow();
  });

  it('the row wait and ROLLBACK are those the RUNNER applies, not the orchestrator settings', () => {
    const fakeDb = { $client: {} };
    const runner = (options: Parameters<typeof sagaTransactionRunner>[1]) =>
      orchestrator({ deliveryTimeoutMs: 20_000 }, { transaction: sagaTransactionRunner(fakeDb, options) });
    // The runner waits for the row for 15 s: a 12 s step does not fit, although the orchestrator default wait is 5 s.
    expect(() => runner({ lockTimeoutMs: 15_000 }).register(sagaWith())).toThrow(/row wait 15000 ms/);
    expect(() => runner({ rollbackTimeoutMs: 4_000 }).register(sagaWith())).toThrow(/ROLLBACK 4000 ms/);
    // The counterpart: a runner with short ceilings accepts a step the orchestrator with deps.lockTimeoutMs 15 s would refuse.
    expect(() =>
      orchestrator(
        { deliveryTimeoutMs: 20_000 },
        { transaction: sagaTransactionRunner(fakeDb, { lockTimeoutMs: 1_000 }), lockTimeoutMs: 15_000 },
      ).register(sagaWith(15_000)),
    ).not.toThrow();
  });

  it.each([Number.NaN, -1, 0, 1.5, Number.POSITIVE_INFINITY])(
    'orchestrator lockTimeoutMs %p: refused in the constructor, not a freeze on the first delivery',
    (lockTimeoutMs) => {
      expect(() => orchestrator(undefined, { lockTimeoutMs })).toThrow(SagaConfigError);
    },
  );

  it.each([
    ['lockTimeoutMs', Number.NaN],
    ['rollbackTimeoutMs', 0],
    ['attempts', 1.5],
  ] as const)('sagaTransactionRunner: %s = %p — SagaConfigError', (name, value) => {
    expect(() => sagaTransactionRunner({ $client: {} }, { [name]: value })).toThrow(SagaConfigError);
  });

  it('an outbox ceiling less than the relay default (10 s): a step of 3 s + 5 s + 2 s is refused; a larger ceiling: a one-minute step is accepted', () => {
    expect(() => orchestrator({ deliveryTimeoutMs: 10_000 }).register(sagaWith(3_000))).toThrow(
      /is not less than the relay delivery ceiling 10000/,
    );
    // The default step (12 s) with a 10 s ceiling is also refused: the check is not disabled.
    expect(() => orchestrator({ deliveryTimeoutMs: 10_000 }).register(sagaWith())).toThrow(SagaConfigError);
    expect(() => orchestrator({ deliveryTimeoutMs: 120_000 }).register(sagaWith(60_000))).not.toThrow();
  });

  it('an outbox without config (not an OutboxStore): refused at startup, not checked against an invented ceiling', () => {
    expect(() => orchestrator(null)).toThrow(/outbox\.config\.deliveryTimeoutMs/);
  });

  it('registerHandlers subscribes the three saga event types', () => {
    const registered: string[] = [];
    orchestrator().registerHandlers({ register: (type: string) => registered.push(type) });
    expect(registered.sort()).toEqual(['saga.command', 'saga.reply', 'saga.timer']);
  });
});

describe('SagaOrchestrator: saga event types and the outbox', () => {
  it('a type longer than varchar(64) or with a merge rule in the outbox: refused at startup', () => {
    expect(() =>
      orchestrator(
        { deliveryTimeoutMs: 20_000 },
        {
          eventTypes: { timer: `t.${'x'.repeat(70)}` },
        },
      ),
    ).toThrow(SagaConfigError);
    expect(() =>
      orchestrator({ deliveryTimeoutMs: 20_000, coalescing: { rules: { 'saga.reply': {} } } }),
    ).toThrow(/merge rule/);
    // The counterpart: a merge rule for ANOTHER type is no obstacle.
    expect(() =>
      orchestrator({ deliveryTimeoutMs: 20_000, coalescing: { rules: { 'orders.changed': {} } } }),
    ).not.toThrow();
  });
});

describe('SagaOrchestrator: configuration checks', () => {
  it('the command, timer and reply types coincide: refused at startup; different own ones are accepted', () => {
    expect(() => orchestrator(undefined, { eventTypes: { timer: 'saga.command' } })).toThrow(/must differ/);
    expect(() => orchestrator(undefined, { eventTypes: { reply: 'saga.timer' } })).toThrow(/must differ/);
    expect(() =>
      orchestrator(undefined, { eventTypes: { command: 'o.cmd', timer: 'o.timer', reply: 'o.reply' } }),
    ).not.toThrow();
  });

  it('the same saga version a second time: register refuses (no silent replacement); another version is accepted', () => {
    const first = sagaWith();
    const target = orchestrator().register(first);
    expect(() => target.register(first)).toThrow(/is already registered/);
    expect(() => target.register(sagaWith())).toThrow(/is already registered/);
    expect(() =>
      target.register(
        defineSaga<{ id: string }>('slow', { version: 2 }).step('a', { execute: noop }).build(),
      ),
    ).not.toThrow();
  });

  it('the definitionUnavailable hook fires only on a "no version / steps diverged" refusal, not on any delivery failure', async () => {
    const events: string[] = [];
    const failing = (error: Error) =>
      orchestrator(undefined, {
        transaction: async () => {
          throw error;
        },
        metrics: { definitionUnavailable: (event) => events.push(`${event.saga}@${event.version}`) },
      });
    const command = {
      commandId: '00000000-0000-4000-8000-000000000000',
      sagaId: 's',
      generation: 0,
      phase: 'execute',
      stepIndex: 0,
      attempt: 1,
    };
    await expect(failing(new Error('connection break')).handle('saga.command', command)).rejects.toThrow(
      'connection break',
    );
    expect(events).toEqual([]);
    // The counterpart: a real definition refusal: the hook is called.
    await expect(
      failing(new SagaDefinitionUnavailableError('order', 3, 'the version is not registered')).handle(
        'saga.command',
        command,
      ),
    ).rejects.toThrow(SagaDefinitionUnavailableError);
    expect(events).toEqual(['order@3']);
  });
});
