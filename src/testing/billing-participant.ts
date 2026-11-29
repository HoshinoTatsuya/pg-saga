import type { OutboxDeliveryPort } from '@hoshinotatsuya/outbox';

import { defineSaga } from '../definition/define-saga';
import { parseSagaCommand } from '../remote/parse-saga-command';
import { sagaReplyMessage } from '../remote/saga-reply-message';
import { sagaReplyOf } from '../remote/saga-reply-of';
import type { SagaCommandMeta } from '../types/saga-command-meta.type';
import { recordEffect, type SagaReplica } from './saga-rig';

/** What the participant does with the next command of a phase: reply, refuse or stay silent (the reply is lost). */
export type BillingMode = 'ok' | 'fail' | 'reject' | 'silent';

/** The participant behaviour per phase: a queue of modes; empty means `ok`. Received commands go to `received`. */
export interface BillingScript {
  readonly execute: BillingMode[];
  readonly compensate: BillingMode[];
  readonly received: SagaCommandMeta[];
}

export const newBillingScript = (): BillingScript => ({ execute: [], compensate: [], received: [] });

/**
 * A participant in the same database: the step effect is one per `stepKey` (the participant inbox),
 * the reply is an outbox event in the same transaction as the effect.
 */
export const billingParticipant =
  (script: BillingScript) =>
  (replica: SagaReplica): ReadonlyArray<readonly [string, OutboxDeliveryPort]> => {
    const port: OutboxDeliveryPort = async (delivery) => {
      const { meta } = parseSagaCommand(delivery.payload);
      script.received.push(meta);
      const mode = script[meta.phase].shift() ?? 'ok';
      if (mode === 'silent') {
        return;
      }
      await replica.transaction(async (tx) => {
        if (mode !== 'ok') {
          await replica.outbox.enqueue(
            tx,
            [
              sagaReplyMessage(
                sagaReplyOf(meta, { ok: false, error: `billing: ${mode}`, retryable: mode === 'fail' }),
              ),
            ],
            replica.clock.now,
          );
          return;
        }
        await replica.inbox.once(tx, 'billing', meta.stepKey, async () => {
          await recordEffect(tx, meta.sagaId, 'billing', meta.phase, meta.attempt);
        });
        // A duplicate by stepKey (a manual retry, a retry after a timeout) gets the same
        // outcome again: the effect already exists, and silence would leave the saga waiting for
        // a reply that will never come.
        await replica.outbox.enqueue(
          tx,
          [sagaReplyMessage(sagaReplyOf(meta, { ok: true, data: { chargeId: `ch-${meta.sagaId}` } }))],
          replica.clock.now,
        );
      });
    };
    // A port per type: a command of the wrong phase under this type (a refund sent
    // as a charge) is a delivery failure, not a silently executed wrong step.
    const only =
      (phase: SagaCommandMeta['phase']): OutboxDeliveryPort =>
      async (delivery, ...rest) => {
        const { meta } = parseSagaCommand(delivery.payload);
        if (meta.phase !== phase) {
          throw new Error(`billing: a command of phase ${meta.phase} came with the type for phase ${phase}`);
        }
        await port(delivery, ...rest);
      };
    return [
      ['billing.charge', only('execute')],
      ['billing.refund', only('compensate')],
    ];
  };

/** A saga with a remote step in the middle: reserve (local) → charge (participant) → ship (local). */
export const paymentSaga = () =>
  defineSaga<{ orderId: string }>('payment', { version: 1 })
    .step('reserve', {
      execute: async (args) => {
        await recordEffect(args.tx, args.sagaId, 'reserve', 'execute', args.attempt);
        return { reservationId: `r-${args.context.orderId}` };
      },
      compensate: (args) => recordEffect(args.tx, args.sagaId, 'reserve', 'compensate', args.attempt),
    })
    .remoteStep<{ chargeId: string }>('charge', {
      command: ({ context, stepKey }) => ({
        eventType: 'billing.charge',
        payload: { orderId: context.orderId, reservationId: context.reservationId, idempotencyKey: stepKey },
      }),
      compensation: ({ context }) => ({
        eventType: 'billing.refund',
        payload: { chargeId: context.chargeId ?? null },
      }),
      timeoutMs: 30_000,
      retry: { maxAttempts: 2, backoffMs: 1_000 },
      compensationRetry: { maxAttempts: 2, backoffMs: 1_000 },
    })
    .step('ship', {
      execute: async (args) => {
        await recordEffect(args.tx, args.sagaId, 'ship', 'execute', args.attempt);
        return { shipped: args.context.chargeId };
      },
    })
    .build();
