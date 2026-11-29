import { SagaPayloadError } from '../errors/saga-payload.error';
import type { SagaCommandMeta } from '../types/saga-command-meta.type';
import { parseSagaCommand } from './parse-saga-command';
import { parseSagaReply } from './parse-saga-reply';
import { sagaReplyMessage } from './saga-reply-message';
import { sagaReplyOf } from './saga-reply-of';

const META: SagaCommandMeta = {
  commandId: '6f1d3b52-a8e4-5c0f-9b7e-2d5a91c3e7f4',
  sagaId: 's-1',
  saga: 'order',
  version: 2,
  generation: 0,
  phase: 'execute',
  stepIndex: 1,
  step: 'charge',
  attempt: 1,
  stepKey: 's-1:execute:1',
};

describe('a command to a participant and a reply', () => {
  it('parsing a command gives the service part and the data; a reply is built from it and parsed back', () => {
    const { meta, data } = parseSagaCommand({ sagaCommand: META, data: { amount: 5 } });
    const ok = sagaReplyOf(meta, { ok: true, data: { chargeId: 'c' } });
    const failed = sagaReplyOf(meta, { ok: false, error: new Error('no money'), retryable: false });

    expect({ meta, data }).toEqual({ meta: META, data: { amount: 5 } });
    expect(parseSagaReply(JSON.parse(JSON.stringify(ok)))).toEqual(ok);
    expect(parseSagaReply(JSON.parse(JSON.stringify(failed)))).toEqual({
      commandId: META.commandId,
      sagaId: 's-1',
      generation: 0,
      phase: 'execute',
      stepIndex: 1,
      attempt: 1,
      outcome: 'failed',
      error: 'Error: no money',
      retryable: false,
    });
  });

  it('the reply event: the id is deterministic from the command, the default type is saga.reply', () => {
    const reply = sagaReplyOf(META, { ok: true });
    expect(sagaReplyMessage(reply)).toEqual(sagaReplyMessage({ ...reply }));
    expect(sagaReplyMessage(reply)).toEqual(
      expect.objectContaining({ eventType: 'saga.reply', aggregateType: 'saga-reply', payload: reply }),
    );
    // A reply has its own aggregate: with FIFO per aggregate it does not wait for deferred commands of the instance.
    expect(sagaReplyMessage(reply).aggregateId).toBe(sagaReplyMessage(reply).id);
    expect(sagaReplyMessage(reply).aggregateId).not.toBe('s-1');

    expect(sagaReplyMessage(reply).id).not.toBe(META.commandId);
  });

  it('an upper-case commandId is accepted and lowered (the inbox key is as the orchestrator issued it)', () => {
    const upper = META.commandId.toUpperCase();
    expect(parseSagaCommand({ sagaCommand: { ...META, commandId: upper } }).meta.commandId).toBe(
      META.commandId,
    );
  });

  it('a format 2 key: accepted with an incarnation; a foreign incarnation and an execution key of the wrong step are refused', () => {
    const meta = {
      ...META,
      incarnation: 1_700_000_000_000,
      stepKey: `${META.sagaId}#1700000000000:${META.phase}:${META.stepIndex}`,
    };
    expect(parseSagaCommand({ sagaCommand: meta }).meta.incarnation).toBe(1_700_000_000_000);
    expect(() => parseSagaCommand({ sagaCommand: { ...meta, incarnation: 1 } })).toThrow(SagaPayloadError);
    expect(() =>
      parseSagaCommand({
        sagaCommand: { ...meta, executeStepKey: `${META.sagaId}#1:execute:${META.stepIndex}` },
      }),
    ).toThrow(SagaPayloadError);
    expect(
      parseSagaCommand({
        sagaCommand: { ...meta, executeStepKey: `${META.sagaId}#1700000000000:execute:${META.stepIndex}` },
      }).meta.executeStepKey,
    ).toBe(`${META.sagaId}#1700000000000:execute:${META.stepIndex}`);
  });

  it.each([
    ['not an object', null],
    ['no sagaCommand', { data: 1 }],
    ['stepKey does not match the address', { sagaCommand: { ...META, stepKey: 's-1:execute:2' } }],
    ['commandId is not a uuid', { sagaCommand: { ...META, commandId: 'x' } }],
    ['attempt 0', { sagaCommand: { ...META, attempt: 0 } }],
    ['a foreign phase', { sagaCommand: { ...META, phase: 'undo' } }],
  ])('command: %s: refused', (_label, payload) => {
    expect(() => parseSagaCommand(payload)).toThrow(SagaPayloadError);
  });

  it.each([
    ['an outcome not from the dictionary', { ...sagaReplyOf(META, { ok: true }), outcome: 'maybe' }],
    ['data is an array', { ...sagaReplyOf(META, { ok: true }), data: [1] }],
    ['retryable is a string', { ...sagaReplyOf(META, { ok: true }), retryable: 'no' }],
    ['no sagaId', { ...sagaReplyOf(META, { ok: true }), sagaId: '' }],
  ])('reply: %s: refused', (_label, payload) => {
    expect(() => parseSagaReply(payload)).toThrow(SagaPayloadError);
  });
});
