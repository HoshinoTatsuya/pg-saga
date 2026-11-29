/**
 * A failure to write a command to the outbox that is DETERMINISTIC: a redelivery of the same
 * command fails in exactly the same way. Such a failure is a step failure (no retries,
 * compensations), not a delivery failure: that one would be retried until DEAD, leaving
 * the instance running forever.
 *
 * Deterministic means a failure of the event CHECK before the write (outbox throws
 * `TypeError`/`RangeError` with the `outbox` prefix before the first query: not JSON, NUL, a payload larger than
 * `maxPayloadBytes`, headers without the `headers` option or of the wrong shape, an id for a type
 * with merging) and a DATA failure on the server (SQLSTATE class 22: a string longer than
 * `varchar(64)` in `event_type`/`aggregate_type` and other data exceptions).
 * Everything else, a database or connection failure (a break, a lock, serialization,
 * a database failure without SQLSTATE), goes out: the outbox retries the delivery.
 */
export const sagaEnqueueRejected = (error: unknown): boolean => {
  let database = false;
  let validation = false;
  let current: unknown = error;
  for (let depth = 0; depth < 8 && current !== null && typeof current === 'object'; depth += 1) {
    const record = current as {
      code?: unknown;
      name?: unknown;
      message?: unknown;
      query?: unknown;
      errno?: unknown;
    };
    if (typeof record.code === 'string' && /^[0-9A-Z]{5}$/.test(record.code)) {
      return record.code.startsWith('22');
    }
    // A database failure without SQLSTATE (a connection break): an outbox or drizzle wrapper or
    // a system socket error, not an event check.
    if (record.name === 'OutboxDatabaseError' || 'query' in record || record.errno !== undefined) {
      database = true;
    }
    // An outbox event check anywhere in the chain (an own wrapper over
    // the outbox wraps it in cause) and by shape: `instanceof` would not recognize a TypeError
    // from another copy or realm.
    if (
      (record.name === 'TypeError' || record.name === 'RangeError') &&
      typeof record.message === 'string' &&
      /^outbox[.:]/.test(record.message)
    ) {
      validation = true;
    }
    current = (current as { cause?: unknown }).cause;
  }
  // An event check is a refusal of the outbox ITSELF before the write: its TypeError and
  // RangeError are signed with the `outbox` prefix. A bare TypeError (a socket of an own
  // wrapper over the outbox, a code error) is not considered deterministic: a step failure
  // would cost an attempt and compensations, and a delivery retry costs only time.
  return !database && validation;
};
