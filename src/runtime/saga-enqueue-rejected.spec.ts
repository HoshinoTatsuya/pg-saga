import { sagaEnqueueRejected } from './saga-enqueue-rejected';

/** A database failure as the outbox returns it: `OutboxDatabaseError` with an SQLSTATE (or without one) and a cause. */
const outboxDatabaseError = (code: string | undefined): Error =>
  Object.assign(new Error('database failure', { cause: Object.assign(new Error('server'), { code }) }), {
    name: 'OutboxDatabaseError',
    operation: 'enqueue',
    code,
  });

/** A drizzle wrapper over a driver failure: SQL and parameters, the cause in cause. */
const drizzleWrapped = (code: string): Error =>
  Object.assign(new Error('Failed query: insert …'), {
    query: 'insert …',
    params: [],
    cause: Object.assign(new Error('value too long'), { code }),
  });

describe('sagaEnqueueRejected: which command write failure is deterministic', () => {
  it.each([
    [
      'an outbox event check (TypeError: not JSON, NUL, headers)',
      new TypeError('outbox: payload contains NUL'),
      true,
    ],
    [
      'an outbox event check (RangeError: maxPayloadBytes, headers without the option)',
      new RangeError('outbox: payload of 1100299 bytes is above the maxPayloadBytes ceiling 1048576'),
      true,
    ],
    [
      'an outbox enqueue check (RangeError: headers without the option)',
      new RangeError('outbox.enqueue: event headers without the headers option'),
      true,
    ],
    // A bare TypeError without database signs is a socket of an own wrapper over the outbox or
    // a code error: not an event check, the delivery will retry.
    [
      'a bare TypeError (a socket of an own wrapper)',
      new TypeError("Cannot read properties of null (reading 'write')"),
      false,
    ],
    ['a bare code RangeError', new RangeError('Invalid array length'), false],
    ['a string longer than varchar(64): 22001 from the outbox', outboxDatabaseError('22001'), true],
    ['data of the wrong shape on the server: 22P02 under the drizzle wrapper', drizzleWrapped('22P02'), true],
    ['an unrepresentable character: 22P05', outboxDatabaseError('22P05'), true],
    // Counterparts: a database or connection failure: the delivery will retry.
    ['serialization: 40001', outboxDatabaseError('40001'), false],
    ['a lock: 55P03', outboxDatabaseError('55P03'), false],
    ['a connection break: 08006', drizzleWrapped('08006'), false],
    ['NOT NULL: 23502 (not data, but the call shape)', outboxDatabaseError('23502'), false],
    ['a database failure without SQLSTATE (a break)', outboxDatabaseError(undefined), false],
    [
      'a socket: ECONNRESET',
      Object.assign(new TypeError('read ECONNRESET'), { errno: -54, code: 'ECONNRESET' }),
      false,
    ],
    ['another code error', new Error('something else'), false],
  ])('%s → %s', (_name, error, expected) => {
    expect(sagaEnqueueRejected(error)).toBe(expected);
  });
});
