import { SagaPayloadError } from '../errors/saga-payload.error';
import { sagaJsonHasNul } from './saga-json-has-nul';
import { sagaOutput } from './saga-output';

describe('sagaOutput', () => {
  it('toJSON() that returned undefined: a step failure (SagaPayloadError), not a TypeError', () => {
    expect(() => sagaOutput('step x', { toJSON: () => undefined })).toThrow(SagaPayloadError);
  });

  it('an object is copied through JSON; nothing gives an empty object; an array, BigInt, NUL are refused', () => {
    expect(sagaOutput('step x', { at: new Date('2026-11-16T00:00:00.000Z') })).toEqual({
      at: '2026-11-16T00:00:00.000Z',
    });
    expect(sagaOutput('step x', undefined)).toEqual({});
    for (const bad of [[1], { n: 1n }, { s: 'a\u0000b' }]) {
      expect(() => sagaOutput('step x', bad)).toThrow(SagaPayloadError);
    }
  });

  it('an object whose toJSON returns a NON-object (a whole Date, an array, a number, a string, null): refused, not keys "0"…"23"', () => {
    for (const bad of [
      new Date('2026-11-01T00:00:00.000Z'),
      { toJSON: () => [1, 2] },
      { toJSON: () => 7 },
      { toJSON: () => 'text' },
      { toJSON: () => null },
    ]) {
      expect(() => sagaOutput('step x', bad)).toThrow(/is not an object/);
    }
    // The counterpart: a toJSON that returns an object gives its fields.
    expect(sagaOutput('step x', { toJSON: () => ({ a: 1 }) })).toEqual({ a: 1 });
  });

  it.each([
    ['Map in a field', { prices: new Map([['a', 1]]) }, /field prices has type Map/],
    ['Set in a field', { tags: new Set(['a']) }, /field tags has type Set/],
    [
      'Error in a field (the message and stack would be lost)',
      { cause: new Error('the warehouse is down') },
      /field cause has type Error/,
    ],
    ['an Error subclass', { cause: new RangeError('x') }, /field cause has type Error/],
    ['Map deep inside', { a: { b: [{ c: new Map() }] } }, /field c has type Map/],
    ['a whole Map', new Map([['a', 1]]), /the step output has type Map/],
    ['WeakMap', { w: new WeakMap() }, /field w has type WeakMap/],
    ['Promise (a forgotten await)', { p: Promise.resolve(1) }, /field p has type Promise/],
  ])('%s: a step failure, not a silent {}', (_name, value, message) => {
    expect(() => sagaOutput('step x', value)).toThrow(SagaPayloadError);
    expect(() => sagaOutput('step x', value)).toThrow(message);
  });

  it('counterparts: a class instance with fields, an empty object, a Date in a field pass', () => {
    class Charge {
      public constructor(public readonly chargeId: string) {}
    }
    expect({
      entity: sagaOutput('step x', { charge: new Charge('c-1') }),
      empty: sagaOutput('step x', { nothing: {} }),
      date: sagaOutput('step x', { at: new Date('2026-11-01T00:00:00.000Z') }),
    }).toEqual({
      entity: { charge: { chargeId: 'c-1' } },
      empty: { nothing: {} },
      date: { at: '2026-11-01T00:00:00.000Z' },
    });
  });

  it('the literal text "\\u0000" (a backslash and five characters, not NUL) is not refused: jsonb stores it', () => {
    expect(sagaOutput('step x', { pattern: '\\u0000', path: 'C:\\u0000dir' })).toEqual({
      pattern: '\\u0000',
      path: 'C:\\u0000dir',
    });
  });
});

describe('sagaJsonHasNul', () => {
  it.each([
    ['NUL', { s: '\u0000' }, true],
    ['NUL after a literal backslash', { s: '\\\u0000' }, true],
    ['NUL in a key', { 'a\u0000': 1 }, true],
    ['a literal \\u0000', { s: '\\u0000' }, false],
    ['two backslashes and u0000', { s: '\\\\u0000' }, false],
    ['without NUL', { s: 'u0000' }, false],
  ])('%s', (_name, value, expected) => {
    expect(sagaJsonHasNul(JSON.stringify(value))).toBe(expected);
  });
});

describe('sagaOutput: a lone surrogate', () => {
  it('half of a surrogate pair in a string or a key: a step failure (jsonb does not store it); a whole pair and the literal text "\\ud83d" are not', () => {
    const cut = 'emoji 😀'.slice(0, -1);
    for (const bad of [{ s: cut }, { [cut]: 1 }, { deep: [{ s: '\udc00' }] }]) {
      expect(() => sagaOutput('step x', bad)).toThrow(/surrogate/);
    }
    expect(sagaOutput('step x', { s: 'emoji 😀', literal: '\\ud83d' })).toEqual({
      s: 'emoji 😀',
      literal: '\\ud83d',
    });
  });
});
