import { SAGA_STATUS } from '../constants/saga-status.constant';
import { defineSaga } from '../definition/define-saga';
import type { SagaInstance } from '../types/saga-instance.type';
import { SagaTransitions } from './saga-transitions';

const noop = async (): Promise<void> => undefined;

/** a (a compensation), b (none), c (a compensation), d remote (a compensation), e (none). */
const definition = defineSaga<{ id: string }>('t', { version: 1 })
  .step('a', { execute: noop, compensate: noop, retry: { maxAttempts: 2, backoffMs: 100 } })
  .step('b', { execute: noop })
  .step('c', { execute: noop, compensate: noop })
  .remoteStep('d', {
    command: () => ({ eventType: 'x', payload: {} }),
    compensation: () => ({ eventType: 'y', payload: {} }),
    timeoutMs: 1_000,
    compensationRetry: { maxAttempts: 2, backoffMs: 100 },
  })
  .step('e', { execute: noop })
  .build();

const NOW = new Date('2026-11-01T12:00:00.000Z');

const instance = (patch: Partial<SagaInstance>): SagaInstance => ({
  id: 's',
  name: 't',
  version: 1,
  steps: definition.steps.map((step) => step.name),
  status: SAGA_STATUS.running,
  stepIndex: 0,
  attempt: 1,
  incarnation: 7,
  generation: 0,
  context: { id: 's' },
  failure: null,
  lastError: null,
  createdAt: new Date(NOW.getTime() - 5_000),
  updatedAt: NOW,
  finishedAt: null,
  wakeAt: null,
  ...patch,
});

/** Run the compensations to the end: the success of each gives the next step. The order of compensation steps. */
const compensationOrder = (start: SagaInstance): string[] => {
  const order: string[] = [];
  let current = start;
  for (let guard = 0; current.status === SAGA_STATUS.compensating && guard < 10; guard += 1) {
    order.push(definition.steps[current.stepIndex]?.name ?? '?');
    current = { ...current, ...SagaTransitions.success(definition, current, {}, NOW).state };
  }
  expect(current.status).toBe(SAGA_STATUS.compensated);
  return order;
};

const definite = { error: 'no', retryable: false, uncertain: false, timedOut: false };

describe('SagaTransitions', () => {
  it.each([
    [0, []],
    [1, ['a']],
    [2, ['a']],
    [3, ['c', 'a']],
    [4, ['d', 'c', 'a']],
  ])(
    'a final refusal of step %i: compensations of the finished ones with a compensation, in reverse order',
    (index, order) => {
      const failed = SagaTransitions.failure(
        definition,
        instance({ stepIndex: index }),
        definite,
        NOW,
        () => 0.5,
      );
      const after = { ...instance({ stepIndex: index }), ...failed.state };

      expect(after.status === SAGA_STATUS.compensated ? [] : compensationOrder(after)).toEqual(order);
      expect(failed.state.failure).toBe('no');
    },
  );

  it('the outcome is unknown (a remote step timeout): the step itself is compensated too', () => {
    const failed = SagaTransitions.failure(
      definition,
      instance({ stepIndex: 3, attempt: 3 }),
      { error: 'timeout', retryable: true, uncertain: true, timedOut: true },
      NOW,
      () => 0.5,
    );

    expect(compensationOrder({ ...instance({ stepIndex: 3 }), ...failed.state })).toEqual(['d', 'c', 'a']);
    expect(failed.journal.map((entry) => entry.event)).toEqual(['step-timed-out']);
  });

  it('retry: attempt +1, a pause by backoff, a command of the same phase and step', () => {
    const failed = SagaTransitions.failure(
      definition,
      instance({ stepIndex: 0, attempt: 1 }),
      { ...definite, retryable: true },
      NOW,
      () => 1,
    );

    expect({ state: failed.state.attempt, command: failed.command }).toEqual({
      state: 2,
      command: {
        phase: 'execute',
        stepIndex: 0,
        attempt: 2,
        generation: 0,
        delayMs: 100,
      },
    });
  });

  it('a compensation failure: a retry, when exhausted, stuck on the same step and without a command', () => {
    const compensating = instance({ status: SAGA_STATUS.compensating, stepIndex: 3, attempt: 1 });
    const retried = SagaTransitions.failure(
      definition,
      compensating,
      { ...definite, retryable: true },
      NOW,
      () => 0,
    );
    const exhausted = SagaTransitions.failure(
      definition,
      { ...compensating, attempt: 2 },
      { ...definite, retryable: true },
      NOW,
      () => 0,
    );

    expect(retried.command).toEqual(
      expect.objectContaining({ phase: 'compensate', stepIndex: 3, attempt: 2 }),
    );
    expect({
      status: exhausted.state.status,
      stepIndex: exhausted.state.stepIndex,
      command: exhausted.command,
    }).toEqual({
      status: SAGA_STATUS.stuck,
      stepIndex: 3,
      command: null,
    });
    expect(exhausted.signals.map((signal) => signal.kind)).toEqual(['stepFailed', 'stuck']);
  });

  it('a success of the last step gives completed with a duration; a success of a middle one gives the next command, the context merged', () => {
    const last = SagaTransitions.success(definition, instance({ stepIndex: 4 }), { z: 1 }, NOW);
    const middle = SagaTransitions.success(definition, instance({ stepIndex: 1, attempt: 2 }), { y: 2 }, NOW);

    expect(last.state.status).toBe(SAGA_STATUS.completed);
    expect(last.signals).toEqual([
      {
        kind: 'stepCompleted',
        event: { saga: 't', sagaId: 's', step: 'e', phase: 'execute', attempt: 1, sinceLastMoveMs: 0 },
      },
      { kind: 'completed', event: { saga: 't', sagaId: 's', durationMs: 5_000 } },
    ]);
    expect({ state: middle.state, command: middle.command }).toEqual({
      state: expect.objectContaining({ stepIndex: 2, attempt: 1, context: { id: 's', y: 2 } }),
      command: { phase: 'execute', stepIndex: 2, attempt: 1, generation: 0, delayMs: null },
    });
  });

  it('the failure text is normalized in the transition itself: NUL cleaned out, the length by the ceiling', () => {
    const transition = SagaTransitions.failure(
      definition,
      instance({}),
      { error: `a\u0000b${'x'.repeat(5_000)}`, retryable: true, uncertain: false, timedOut: false },
      NOW,
      () => 0.5,
    );
    const detail = transition.journal[0]?.detail ?? '';
    expect({ nul: detail.includes('\u0000'), long: detail.length <= 2_000 }).toEqual({
      nul: false,
      long: true,
    });
  });

  it('an unknown outcome of a step without a compensation: an uncompensated-uncertain entry; with a compensation, none', () => {
    const bare = defineSaga<{ id: string }>('u', { version: 1 })
      .step('a', { execute: noop, compensate: noop })
      .remoteStep('r', {
        command: () => ({ eventType: 'x', payload: {} }),
        timeoutMs: 1_000,
        retry: { maxAttempts: 1 },
      })
      .build();
    const at = (def: typeof bare, index: number) =>
      SagaTransitions.failure(
        def,
        instance({ name: def.name, steps: def.steps.map((step) => step.name), stepIndex: index }),
        { error: 'no reply', retryable: true, uncertain: true, timedOut: true },
        NOW,
        () => 0.5,
      ).journal.map((entry) => entry.event);

    expect(at(bare, 1)).toEqual(['step-timed-out', 'uncompensated-uncertain']);
    // Step d in the shared definition is remote WITH a compensation: no mark.
    expect(at(definition, 3)).not.toContain('uncompensated-uncertain');
  });

  it('compensationFrom: the nearest step with a compensation not above from; none gives -1', () => {
    expect([4, 3, 2, 1, 0, -1].map((from) => SagaTransitions.compensationFrom(definition, from))).toEqual([
      3, 3, 2, 0, 0, -1,
    ]);
  });

  describe('cancel', () => {
    it.each([
      // [the cancellation step, the compensations in order]: the current local step is not done:
      // its compensation does not run; the remote one (d) has an unknown outcome and is compensated.
      [1, ['a']],
      [2, ['a']],
      [3, ['d', 'c', 'a']],
      [4, ['d', 'c', 'a']],
    ])(
      'at step %i: compensations of the done ones (and of the current remote one) in reverse order',
      (index, order) => {
        const cancelled = SagaTransitions.cancel(definition, instance({ stepIndex: index }), 'customer', NOW);
        expect(compensationOrder({ ...instance({ stepIndex: index }), ...cancelled.state })).toEqual(order);
        expect({ generation: cancelled.state.generation, signals: cancelled.signals }).toEqual({
          generation: 1,
          signals: [],
        });
      },
    );

    it('a local step with a compensation (c) is not done: the first compensation is below it (a), not it itself', () => {
      const cancelled = SagaTransitions.cancel(definition, instance({ stepIndex: 2 }), 'customer', NOW);
      expect(cancelled.command).toEqual({
        phase: 'compensate',
        stepIndex: 0,
        attempt: 1,
        generation: 1,
        delayMs: null,
      });
      // The counterpart: the current REMOTE step (d) is compensated itself: the command may have been sent.
      const atD = SagaTransitions.cancel(definition, instance({ stepIndex: 3 }), 'customer', NOW);
      expect(atD.command?.stepIndex).toBe(3);
    });

    it('a remote step WITHOUT a compensation: an uncompensated-uncertain entry, as on a timeout; with a compensation, none', () => {
      const bare = defineSaga<{ id: string }>('u', { version: 1 })
        .step('a', { execute: noop, compensate: noop })
        .remoteStep('r', { command: () => ({ eventType: 'x', payload: {} }), timeoutMs: 1_000 })
        .build();
      const events = (def: typeof bare, index: number) =>
        SagaTransitions.cancel(
          def,
          instance({
            name: def.name,
            steps: def.steps.map((step) => step.name),
            stepIndex: index,
            attempt: 2,
          }),
          'customer',
          NOW,
        ).journal.map((entry) => `${entry.event}:${entry.step ?? ''}:${entry.generation}`);
      expect(events(bare, 1)).toEqual(['saga-cancelled::1', 'uncompensated-uncertain:r:0']);
      expect(events(definition, 3)).toEqual(['saga-cancelled::1']);
      // The counterpart: a local step without a compensation (b) is not done: there is no uncertainty.
      expect(events(definition, 1)).toEqual(['saga-cancelled::1']);
    });

    it('nothing to compensate: compensated at once, without a signal, but with a notification command to its own address', () => {
      const cancelled = SagaTransitions.cancel(
        definition,
        instance({ stepIndex: 0, attempt: 2, generation: 3 }),
        'customer',
        NOW,
      );
      expect({
        status: cancelled.state.status,
        signals: cancelled.signals,
        command: cancelled.command,
      }).toEqual({
        status: SAGA_STATUS.compensated,
        signals: [],
        command: { phase: 'compensate', stepIndex: 0, attempt: 2, generation: 4, delayMs: null },
      });
    });
  });
});
