import { runInNewContext } from 'node:vm';

import { PoolerIncompatibleError } from '@hoshinotatsuya/pg-runtime';
import { DrizzleQueryError } from 'drizzle-orm';

import { sagaErrorText } from './saga-error-text';

describe('sagaErrorText', () => {
  it('a query failure: the server code and message from cause, the driver SQL and parameters are not included', () => {
    const server = Object.assign(new Error('canceling statement due to lock timeout'), { code: '55P03' });
    const wrapper = new Error('Failed query: UPDATE accounts SET owner = $1\nparams: John Smith,4276-0000', {
      cause: server,
    });
    const text = sagaErrorText(wrapper);
    expect(text).toBe('[55P03] Error: canceling statement due to lock timeout');
    expect(text).not.toContain('John');
    expect(text).not.toContain('params');
  });

  it('the drizzle wrapper format is pinned: a real DrizzleQueryError gives the server code and message, without SQL and params', () => {
    // If the format changes with a drizzle update, the check here goes red, instead of personal data in the journal.
    const server = Object.assign(new Error('canceling statement due to lock timeout'), { code: '55P03' });
    const text = sagaErrorText(new DrizzleQueryError('SELECT * FROM t WHERE email = $1', ['a@b.c'], server));
    expect(text).toBe('[55P03] Error: canceling statement due to lock timeout');
  });

  it('the params tail is cut from any message; a failure without a description is not passed off as a hidden driver text', () => {
    expect(sagaErrorText(new Error('another driver: SELECT $1\n params: 4276-0000'))).toBe(
      'Error: another driver: SELECT $1',
    );
    expect([sagaErrorText(undefined), sagaErrorText(null)]).toEqual([
      'failure without a description',
      'failure without a description',
    ]);
  });

  it('a pg-runtime refusal of a statement sent through tx: the same text wrapped by drizzle (as a step sees it, and as pg-runtime up to 0.10 threw it) and as itself with drizzle error in queryError (pg-runtime 0.11 entry points), without the statement and its parameters', () => {
    const refusal = (): PoolerIncompatibleError =>
      new PoolerIncompatibleError(['SET without LOCAL: the setting stays on the server connection']);
    const statement = "SET app.secret = 'card 4276-0000'";
    const wrapped = new DrizzleQueryError(statement, ['4276-0000'], refusal());
    const unwrapped = refusal();
    // The shape pg-runtime 0.11 gives: drizzle's error kept, not enumerable, its cause is the refusal itself.
    Object.defineProperty(unwrapped, 'queryError', {
      value: new DrizzleQueryError(statement, ['4276-0000'], unwrapped),
      enumerable: false,
    });
    const texts = [sagaErrorText(wrapped), sagaErrorText(unwrapped)];
    expect(texts).toEqual([
      `PoolerIncompatibleError: ${refusal().message}`,
      `PoolerIncompatibleError: ${refusal().message}`,
    ]);
    for (const text of texts) {
      expect(text).not.toContain('4276');
      expect(text).not.toContain('Failed query');
    }
  });

  it('only a wrapper without a cause: a neutral text, not SQL with parameters', () => {
    expect(sagaErrorText(new Error('Failed query: SELECT 1\nparams: secret'))).not.toContain('secret');
  });

  it('a cause chain is joined by an arrow; an ordinary failure gives the name and the message', () => {
    const root = new TypeError('no field');
    expect(sagaErrorText(new Error('the step failed', { cause: root }))).toBe(
      'Error: the step failed ← TypeError: no field',
    );
    expect(sagaErrorText('a string')).toBe('a string');
  });

  it('NUL is cleaned out; truncation at the ceiling does not split a surrogate pair', () => {
    expect(sagaErrorText(new Error('a\u0000b'))).toBe('Error: ab');
    const emoji = '😀'.repeat(10);
    const cut = sagaErrorText(emoji, 6);
    expect(cut.endsWith('…')).toBe(true);
    // The rest has no dangling half of a pair: every pair is whole.
    expect(Array.from(cut.slice(0, -1)).every((ch) => ch === '😀')).toBe(true);
    expect(sagaErrorText('x'.repeat(10), 5)).toBe('xxxx…');
  });
});

describe('sagaErrorText: a value String() does not take, and a lone surrogate', () => {
  it.each([
    ['an object without a prototype', () => Object.create(null)],
    [
      'toString throws',
      () => ({
        toString() {
          throw new Error('no');
        },
      }),
    ],
    [
      'a Proxy that throws on any read',
      () =>
        new Proxy(
          {},
          {
            get() {
              throw new Error('trap');
            },
            getPrototypeOf() {
              throw new Error('trap');
            },
          },
        ),
    ],
    [
      'a BigInt field and a loop without a prototype',
      () => Object.assign(Object.create(null), { n: 1n, self: null }),
    ],
  ])('%s: a text, not a TypeError', (_name, make) => {
    const value = make();
    expect(() => sagaErrorText(value)).not.toThrow();
    expect(sagaErrorText(value).length).toBeGreaterThan(0);
    // In a cause too: walking the chain does not break on it.
    expect(sagaErrorText(new Error('the step failed', { cause: value }))).toMatch(
      /^Error: the step failed ← /,
    );
  });

  it('an error from another realm (vm): the name is kept', () => {
    const foreign = runInNewContext('new TypeError("foreign")') as unknown;
    expect(foreign instanceof Error).toBe(false);
    expect(sagaErrorText(foreign)).toBe('TypeError: foreign');
  });

  it('a lone surrogate (truncation in the middle of an emoji) is replaced: jsonb accepts the text', () => {
    const cut = 'input refusal 😀'.slice(0, -1);
    expect(cut.isWellFormed()).toBe(false);
    const text = sagaErrorText(new Error(cut));
    expect({ wellFormed: text.isWellFormed(), text }).toEqual({
      wellFormed: true,
      text: 'Error: input refusal �',
    });
    expect(sagaErrorText('x\udc00y\u0000').isWellFormed()).toBe(true);
    expect(sagaErrorText('x\udc00y\u0000')).toBe('x�y');
  });
});
