import type { SagaCommandPayload } from '../types/saga-command-payload.type';
import { sagaMessageBelongs } from './saga-message-belongs';
import { sagaMessageId } from './saga-message-id';

const INCARNATION = 140_737_488_355_327;
const address = { sagaId: 'order:1', generation: 0, phase: 'execute', stepIndex: 1, attempt: 1 } as const;

const message = (commandId: string): SagaCommandPayload => ({ commandId, ...address });

/**
 * The ids that version 0.1.0 issued for the address `order:1`/0/execute/1/1, as
 * LITERALS: computed separately (uuid v5 by SHA-1 of the package namespace and the
 * string `kind␟sagaId␟generation␟phase␟step␟attempt` of its formula), not by the same
 * function that is being checked. Otherwise a change of the formula without the incarnation would pass
 * the spec, and in-flight 0.1.0 messages would stop being accepted.
 */
const V010 = {
  timer: '5c5c3921-6adc-550a-a304-d5efc1c14cb6',
  command: '4d508536-6093-58c1-b51c-6420bc6ad454',
  remote: '9fd96c7c-7340-5478-a25f-0d3a6d8096db',
} as const;

describe('sagaMessageBelongs: the message was issued by this incarnation', () => {
  const current = sagaMessageId.timer({ ...address, incarnation: INCARNATION });
  const previous = sagaMessageId.timer({ ...address, incarnation: INCARNATION - 1 });

  it('0.1.0 format ids (without an incarnation) are exactly the ones 0.1.0 issued', () => {
    expect({
      timer: sagaMessageId.timer({ ...address, incarnation: null }),
      command: sagaMessageId.command({ ...address, incarnation: null }),
      remote: sagaMessageId.remote({ ...address, incarnation: null }),
    }).toEqual(V010);
  });

  it.each([
    ['an id of this incarnation', INCARNATION, current, true],
    ['an id of a previous incarnation of the same saga id (before prune)', INCARNATION, previous, false],
    ['a 0.1.0 format id for a 0.2.0 instance', INCARNATION, V010.timer, false],
    ['a 0.1.0 format id for an instance started by 0.1.0 (an in-flight message)', null, V010.timer, true],
    ['an id with an incarnation for an instance started by 0.1.0', null, current, false],
    [
      'an arbitrary uuid for an instance started by 0.1.0',
      null,
      '00000000-0000-4000-8000-000000000000',
      false,
    ],
    [
      'an id of another message kind (a command instead of a timer)',
      INCARNATION,
      sagaMessageId.command({ ...address, incarnation: INCARNATION }),
      false,
    ],
    ['an id of another kind for a 0.1.0 instance (a command instead of a timer)', null, V010.command, false],
  ] as const)('%s → %s', (_name, incarnation, id, expected) => {
    expect(sagaMessageBelongs('timer', { id: 'order:1', incarnation }, message(id))).toBe(expected);
  });

  it('the address fields take part in the id: another attempt with the same id is not ours', () => {
    expect(
      sagaMessageBelongs(
        'timer',
        { id: 'order:1', incarnation: INCARNATION },
        { ...message(current), attempt: 2 },
      ),
    ).toBe(false);
    expect(
      sagaMessageBelongs(
        'timer',
        { id: 'order:1', incarnation: null },
        { ...message(V010.timer), attempt: 2 },
      ),
    ).toBe(false);
  });
});
