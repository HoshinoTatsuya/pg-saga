import { SAGA_STATUS } from '../constants/saga-status.constant';
import type { SagaInstance } from '../types/saga-instance.type';
import type { SagaReply } from '../types/saga-reply.type';
import { sagaLateReply } from './saga-late-reply';

const NOW = new Date('2026-11-01T12:00:00.000Z');

const instance = (status: SagaInstance['status']): SagaInstance => ({
  id: 's',
  name: 'payment',
  version: 1,
  steps: ['reserve', 'charge', 'ship'],
  status,
  stepIndex: 2,
  attempt: 1,
  incarnation: 7,
  generation: 1,
  context: {},
  failure: null,
  lastError: null,
  createdAt: NOW,
  updatedAt: NOW,
  finishedAt: null,
  wakeAt: null,
});

const reply = (generation: number, phase: SagaReply['phase'], stepIndex: number): SagaReply => ({
  commandId: '00000000-0000-4000-8000-000000000000',
  sagaId: 's',
  generation,
  phase,
  stepIndex,
  attempt: 1,
  outcome: 'ok',
});

const STATUSES = Object.values(SAGA_STATUS);
const FACTS = [
  { dispatched: false, done: false },
  { dispatched: true, done: false },
  { dispatched: true, done: true },
  { dispatched: false, done: true },
];

/** All statuses as a literal: the group runner plans the number of `it.each` tests by the text. */
const STATUS_ROWS = [
  'running',
  'compensating',
  'completed',
  'compensated',
  'stuck',
  'resolved',
  'blocked',
] as const;

describe('sagaLateReply: a table of status × generation × phase × step × what the journal knows', () => {
  it('the sample is complete: all statuses; per status 2 generations × 2 phases × 2 steps × 4 journal states', () => {
    expect([...STATUS_ROWS].sort()).toEqual([...STATUSES].sort());
    expect(FACTS).toHaveLength(4);
  });

  // One table row per status, all 32 combinations at once, compared as a whole:
  // an entry only when "the command was sent, the step is not done", whatever the status,
  // the generation, the phase and the step.
  it.each(STATUS_ROWS)('%s', (status) => {
    const rows = [1, 0].flatMap((generation) =>
      (['execute', 'compensate'] as const).flatMap((phase) =>
        [2, 1].flatMap((stepIndex) => FACTS.map((facts) => ({ generation, phase, stepIndex, facts }))),
      ),
    );
    expect(rows).toHaveLength(32);
    const actual = rows.map(
      ({ generation, phase, stepIndex, facts }) =>
        sagaLateReply(instance(status), reply(generation, phase, stepIndex), facts) !== null,
    );
    expect(actual).toEqual(rows.map(({ facts }) => facts.dispatched && !facts.done));
  });

  it.each([
    [
      'a compensation of a stuck one',
      SAGA_STATUS.stuck,
      1,
      'compensate',
      /the compensation was done by the participant.*stuck/,
    ],
    [
      'a step success after the rollback began',
      SAGA_STATUS.compensating,
      1,
      'execute',
      /after the rollback began.*compensating/,
    ],
    [
      // resolved can also come from running (a stalled one resolved without a rollback): "after the rollback began" is wrong.
      'a step success of one resolved by hand',
      SAGA_STATUS.resolved,
      1,
      'execute',
      /^step success after the instance was resolved by hand \(resolved\)/,
    ],
    [
      'a success of a generation before a manual retry',
      SAGA_STATUS.running,
      0,
      'execute',
      /generation 0 after a manual retry \(generation 1\)/,
    ],
  ] as const)('entry text: %s', (_name, status, generation, phase, text) => {
    const entry = sagaLateReply(instance(status), reply(generation, phase, 1), {
      dispatched: true,
      done: false,
    });
    expect(entry).toEqual({
      event: 'late-reply',
      phase,
      stepIndex: 1,
      step: 'charge',
      attempt: 1,
      generation,
      detail: expect.stringMatching(text),
    });
  });
});
