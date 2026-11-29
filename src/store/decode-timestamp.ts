import { sagaValueText } from '../runtime/saga-value-text';

/**
 * `timestamptz` from a response → a Date. drizzle over node-postgres returns time
 * AS A STRING (its own type parsers on the connection), plain `pg` returns what the
 * GLOBAL parser of type 1184 returned. The text is parsed here, not by the global
 * parser: the application has the right to override it (strings, luxon, dayjs), and
 * then reading an instance would fail on every saga message. The format is the Postgres
 * output with `DateStyle = ISO` (`2026-11-01 12:00:00.123456+03:30`); an object
 * with `toJSON()` (a wrapper of the application parser) is read by its ISO string.
 */
export const decodeTimestamp = (value: unknown): Date => {
  if (value instanceof Date) {
    if (Number.isNaN(value.getTime())) {
      throw new Error('pg-saga: the time from the database is an invalid date (Invalid Date)');
    }
    return value;
  }
  const text =
    typeof value === 'string'
      ? value
      : typeof (value as { toJSON?: unknown } | null)?.toJSON === 'function'
        ? (value as { toJSON(): unknown }).toJSON()
        : undefined;
  const match =
    typeof text === 'string'
      ? /^(\d{4,})-(\d{2})-(\d{2})[ T](\d{2}):(\d{2}):(\d{2})(?:\.(\d+))?(?:(Z)|([+-])(\d{2})(?::?(\d{2}))?(?::?(\d{2}))?)$/.exec(
          text,
        )
      : null;
  if (match === null) {
    throw new Error(
      `pg-saga: the time from the database could not be parsed: ${sagaValueText(text ?? value)}; expected a Date or a Postgres timestamptz text ` +
        '(DateStyle ISO); is the type 1184 parser in pg overridden so that it returns neither?',
    );
  }
  const [, year, month, day, hour, minute, second, fraction, , sign, offsetH, offsetM, offsetS] = match;
  const date = new Date(0);
  date.setUTCFullYear(Number(year), Number(month) - 1, Number(day));
  date.setUTCHours(
    Number(hour),
    Number(minute),
    Number(second),
    Number((fraction ?? '').padEnd(3, '0').slice(0, 3)),
  );
  const offsetMs = (Number(offsetH ?? 0) * 3_600 + Number(offsetM ?? 0) * 60 + Number(offsetS ?? 0)) * 1_000;
  return new Date(date.getTime() - (sign === '-' ? -offsetMs : offsetMs));
};
