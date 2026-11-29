import { durationMs } from '../config/config-duration';
import { identifier } from '../config/config-identifier';
import { integer } from '../config/config-integer';
import { sagaName } from '../config/config-name';
import { defineSaga } from '../definition/define-saga';
import { SagaConfigError } from '../errors/saga-config.error';
import { SagaPayloadError } from '../errors/saga-payload.error';
import { parseSagaCommand } from '../remote/parse-saga-command';
import { parseSagaReply } from '../remote/parse-saga-reply';
import { sagaUpgradeSql } from '../schema/saga-upgrade-sql';
import { decodeTimestamp } from '../store/decode-timestamp';
import { parseSagaCommandPayload } from './parse-saga-command-payload';
import { payloadCount } from './payload-count';
import { sagaOutput } from './saga-output';
import { sagaValueText } from './saga-value-text';

const ADDRESS = {
  commandId: '00000000-0000-4000-8000-000000000000',
  sagaId: 's',
  generation: 0,
  phase: 'execute',
  stepIndex: 0,
  attempt: 1,
};

/** A value on which `String()` throws. */
const bare = (): unknown => Object.create(null);

/**
 * The "String(value) without protection" class: every place where an external value (a setting,
 * a parsed message, a step output) gets into a failure text answers with ITS OWN
 * refusal naming the field, not a TypeError "Cannot convert object to primitive value".
 */
describe('the failure text about an unconvertible value', () => {
  it('sagaValueText: an object without a prototype, a broken toString, a throwing Proxy give a text', () => {
    const trap = new Proxy(
      {},
      {
        get() {
          throw new Error('trap');
        },
      },
    );
    expect([sagaValueText(bare()), sagaValueText(trap), sagaValueText('x'), sagaValueText(1n)]).toEqual([
      '[object Object]',
      '[the value cannot be converted to text]',
      'x',
      '1',
    ]);
  });

  it.each([
    ['integer', () => integer('f', bare(), 1), SagaConfigError],
    ['durationMs', () => durationMs('f', bare()), SagaConfigError],
    ['identifier', () => identifier('f', bare()), SagaConfigError],
    ['sagaName', () => sagaName('f', bare()), SagaConfigError],
    [
      'a builder step name',
      () => defineSaga('x', { version: 1 }).step(bare() as string, {} as never),
      SagaConfigError,
    ],
    [
      'the sagaUpgradeSql time zone',
      () =>
        sagaUpgradeSql({ instances: 'i', journal: 'j', outbox: 'o', outboxNaiveTimeZone: bare() as string }),
      SagaConfigError,
    ],
    [
      'a message address',
      () => parseSagaCommandPayload('command', { ...ADDRESS, commandId: bare() }),
      SagaPayloadError,
    ],
    [
      'a message phase',
      () => parseSagaCommandPayload('command', { ...ADDRESS, phase: bare() }),
      SagaPayloadError,
    ],
    ['a message integer', () => payloadCount('command', bare(), 0), SagaPayloadError],
    ['a reply outcome', () => parseSagaReply({ ...ADDRESS, outcome: bare() }), SagaPayloadError],
    [
      'a field of a command to a participant',
      () => parseSagaCommand({ sagaCommand: { ...ADDRESS, saga: bare() }, data: {} }),
      SagaPayloadError,
    ],
    [
      'the output toJSON throws an object without a prototype',
      () =>
        sagaOutput('step', {
          toJSON() {
            throw Object.create(null);
          },
        }),
      SagaPayloadError,
    ],
  ] as const)('%s: its own refusal, not a TypeError', (_name, run, kind) => {
    expect(run).toThrow(kind);
  });

  it('the time from the database as an unconvertible value: a refusal with a reason, not a TypeError', () => {
    expect(() => decodeTimestamp(bare())).toThrow(
      /the time from the database could not be parsed: \[object Object\]/,
    );
  });
});
