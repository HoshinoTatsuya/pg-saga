import { defineSaga } from '../definition/define-saga';
import { SagaStepRejectedError } from '../errors/saga-step-rejected.error';
import type { SagaStepArgs } from '../types/saga-step-args.type';
import { recordEffect } from './saga-rig';

/**
 * The failure scenario: how many times to fail (`n` means the first n attempts, `always`),
 * `reject` is a final refusal, `hang` means hang until the signal. The key is the step name.
 */
export interface FailureScript {
  readonly execute: Map<string, number | 'always' | 'reject' | 'hang'>;
  readonly compensate: Map<string, number | 'always' | 'reject'>;
  /** A call inside the step BEFORE its effect (races, a connection break). */
  inside?: ((step: string, args: SagaStepArgs<unknown>) => Promise<void>) | undefined;
}

export const newScript = (): FailureScript => ({ execute: new Map(), compensate: new Map() });

const shouldFail = (rule: number | 'always' | 'reject' | 'hang' | undefined, attempt: number): boolean =>
  rule === 'always' || (typeof rule === 'number' && attempt <= rule);

const runScripted = async (
  script: FailureScript,
  step: string,
  phase: 'execute' | 'compensate',
  args: SagaStepArgs<unknown>,
): Promise<void> => {
  await script.inside?.(step, args);
  const rule = script[phase].get(step);
  if (rule === 'reject') {
    throw new SagaStepRejectedError(`${step}: final refusal`);
  }
  if (rule === 'hang') {
    await new Promise((_resolve, reject) => {
      args.signal.addEventListener('abort', () => reject(args.signal.reason), { once: true });
    });
  }
  // The effect is written BEFORE the failure: the check sees that the step rollback removed it too.
  await recordEffect(args.tx, args.sagaId, step, phase, args.attempt);
  if (shouldFail(rule, args.attempt)) {
    throw new Error(`${step}: attempt ${args.attempt} failed`);
  }
};

/**
 * A saga of four local steps: `reserve` (a compensation), `notify` (WITHOUT
 * a compensation: skipped on rollback), `charge` (a compensation), `ship`
 * (a compensation). Every step writes an effect in its transaction and gives a field to the
 * context; the next step checks that it sees the fields of the previous ones.
 */
export const orderSaga = (script: FailureScript, version = 1, timeoutMs?: number) =>
  defineSaga<{ orderId: string }>('order', { version })
    .step('reserve', {
      execute: async (args) => {
        await runScripted(script, 'reserve', 'execute', args);
        return { reservationId: `r-${args.context.orderId}` };
      },
      compensate: (args) => runScripted(script, 'reserve', 'compensate', args),
      retry: { maxAttempts: 3, backoffMs: 1_000 },
      compensationRetry: { maxAttempts: 3, backoffMs: 1_000 },
      ...(timeoutMs === undefined ? {} : { timeoutMs }),
    })
    .step('notify', {
      execute: async (args) => {
        await runScripted(script, 'notify', 'execute', args);
      },
      retry: { maxAttempts: 3, backoffMs: 1_000 },
    })
    .step('charge', {
      execute: async (args) => {
        if (args.context.reservationId !== `r-${args.context.orderId}`) {
          throw new SagaStepRejectedError('the context did not reach the charge step');
        }
        await runScripted(script, 'charge', 'execute', args);
        return { chargeId: `c-${args.context.reservationId}` };
      },
      compensate: (args) => runScripted(script, 'charge', 'compensate', args),
      retry: { maxAttempts: 3, backoffMs: 1_000 },
      compensationRetry: { maxAttempts: 3, backoffMs: 1_000 },
    })
    .step('ship', {
      execute: async (args) => {
        await runScripted(script, 'ship', 'execute', args);
        return { shipped: args.context.chargeId };
      },
      compensate: (args) => runScripted(script, 'ship', 'compensate', args),
      retry: { maxAttempts: 3, backoffMs: 1_000 },
      compensationRetry: { maxAttempts: 3, backoffMs: 1_000 },
    })
    .build();
