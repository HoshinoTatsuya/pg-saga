import { types } from 'pg';

import { decodeTimestamp } from './decode-timestamp';

/** The default driver parser is the reference: our own parsing must match it. */
const DRIVER = types.getTypeParser(types.builtins.TIMESTAMPTZ) as (text: string) => Date;

describe('decodeTimestamp: own parsing of timestamptz text, independent of the global pg parser', () => {
  it.each([
    '2026-11-01 12:00:00+00',
    '2026-11-01 12:00:00.5+00',
    '2026-11-01 12:00:00.123456+00',
    '2026-11-01 12:00:00.999999-03',
    '2026-11-01 15:30:00.25+05:30',
    '1999-12-31 23:59:59.001+14',
    '0950-03-04 01:02:03-00:25:21',
  ])('%s: as with the default driver parser', (text) => {
    expect(decodeTimestamp(text).toISOString()).toBe(DRIVER(text).toISOString());
  });

  it('a Date as is; an object with toJSON (a luxon/dayjs wrapper) by its ISO string', () => {
    const date = new Date('2026-11-01T12:00:00.000Z');
    expect(decodeTimestamp(date)).toBe(date);
    expect(decodeTimestamp({ toJSON: () => '2026-11-01T15:00:00.000+03:00' }).toISOString()).toBe(
      '2026-11-01T12:00:00.000Z',
    );
  });

  it('not a time: a refusal with a reason (an overridden parser), not a bare "not a time"', () => {
    for (const bad of ['infinity', 'yesterday', 42, null, new Date(Number.NaN)]) {
      expect(() => decodeTimestamp(bad)).toThrow(/pg-saga: the time from the database/);
    }
    expect(() => decodeTimestamp('the day before yesterday')).toThrow(/type 1184 parser/);
  });
});
