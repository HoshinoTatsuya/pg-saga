/**
 * A type probe: a realistic use of the public API as a consumer writes
 * it, under `tsc --strict` (with `exactOptionalPropertyTypes`). It is compiled by
 * `saga-context-types.spec.ts`: not a single error. Negative cases are marked
 * `@ts-expect-error`: if a type becomes too wide (`any`), the directive
 * stays without an error, and that is a compile error too.
 */
import type { OutboxTransaction } from '@hoshinotatsuya/outbox';

import {
  defineSaga,
  type SagaAdmin,
  type SagaCommandMeta,
  type SagaContext,
  type SagaDefinition,
  type SagaOrchestrator,
  sagaReplyMessage,
  sagaReplyOf,
} from '../index';

// The input is an INTERFACE (the usual DTO shape), not a type alias.
interface OrderInput {
  orderId: string;
  amount: number;
}
export const interfaceInput = defineSaga<OrderInput>('t1', { version: 1 })
  .step('a', { execute: async ({ context }) => ({ seen: `${context.orderId}:${context.amount}` }) })
  .step('b', {
    execute: async ({ context }) => {
      const seen: string = context.seen;
      // @ts-expect-error a field no step provides is not in the context
      void context.missing;
      return { seen };
    },
  })
  .build();

// A step output is an interface and a class instance (an entity from a repository).
interface Reservation {
  reservationId: string;
}
class ChargeEntity {
  public constructor(public readonly chargeId: string) {}
}
const reserve = async (): Promise<Reservation> => ({ reservationId: 'r' });
export const interfaceOutput = defineSaga<{ orderId: string }>('t2', { version: 1 })
  .step('reserve', { execute: async () => reserve() })
  .step('charge', { execute: async () => new ChargeEntity('c') })
  .step('use', {
    execute: async ({ context }) => {
      const r: string = context.reservationId;
      const c: string = context.chargeId;
      return { both: r + c };
    },
  })
  .build();

// A local compensation of a step that CHANGES a field type: the context is the one after the step.
export const localRetype = defineSaga<{ status: 'new'; orderId: string }>('t3', { version: 1 })
  .step('pay', {
    execute: async () => ({ status: 'paid' as const }),
    compensate: async ({ context }) => {
      const status: 'paid' = context.status;
      const orderId: string = context.orderId;
      void status;
      void orderId;
    },
  })
  .build();

// A remote compensation of a step that changes a field type: the outcome is unknown, the field has
// the old OR the new type, a new field is optional.
export const remoteRetype = defineSaga<{ status: 'new'; orderId: string }>('t4', { version: 1 })
  .remoteStep<{ status: 'charged'; chargeId: string }>('charge', {
    command: ({ context }) => ({ eventType: 'c', payload: context.orderId }),
    compensation: ({ context }) => {
      const orderId: string = context.orderId;
      const status: 'new' | 'charged' = context.status;
      const chargeId: string | undefined = context.chargeId;
      // @ts-expect-error the step output may not have arrived: chargeId is optional
      const sure: string = context.chargeId;
      void sure;
      return { eventType: 'r', payload: { orderId, status, chargeId: chargeId ?? null } };
    },
    timeoutMs: 1_000,
  })
  .step('after', {
    execute: async ({ context }) => {
      // After the step the output fields are as they arrived.
      const status: 'charged' = context.status;
      const chargeId: string = context.chargeId;
      return { done: `${status}:${chargeId}` };
    },
  })
  .build();

// start and register: the input is checked, the context after the steps does not get in the way.
declare const orchestrator: SagaOrchestrator;
declare const tx: OutboxTransaction;
export const startTyped = async (): Promise<void> => {
  orchestrator.register(interfaceOutput).register(localRetype).register(interfaceInput);
  await orchestrator.start(tx, interfaceOutput, { id: 'x', input: { orderId: 'o' } });
  await orchestrator.start(tx, interfaceInput, { id: 'x', input: { orderId: 'o', amount: 1 } });
  // @ts-expect-error an input of a foreign shape does not compile
  await orchestrator.start(tx, interfaceOutput, { id: 'x', input: { wrong: 1 } });
};

// A generic factory in the consumer: SagaDefinition<Input, Ctx> as a parameter.
export const runAny = async <I extends SagaContext>(definition: SagaDefinition<I, SagaContext>, input: I) =>
  orchestrator.start(tx, definition, { id: 'y', input });

// A step without output, then a step reads the input; narrowing a field by a step output.
export const narrowing = defineSaga<{ note?: string; amount: number | null }>('t8', { version: 1 })
  .step('noop', { execute: async () => {} })
  .step('fix', { execute: async () => ({ amount: 5 }) })
  .step('read', {
    execute: async ({ context }) => {
      const amount: number = context.amount;
      const note: string | undefined = context.note;
      return { r: `${amount}${note ?? ''}` };
    },
  })
  .build();

// The admin: retry with a context patch and an idle threshold.
declare const admin: SagaAdmin;
export const adminCalls = async (): Promise<void> => {
  await admin.retry('id', 'note', { contextPatch: { amount: 100 } });
  await admin.retry('id', null, { stalledForMs: 30 * 24 * 60 * 60 * 1_000 });
};

// The input is a discriminated union: the variant fields are not lost after the steps (both
// after a step without output and after a step with output).
type KindInput = { kind: 'retail'; sku: string } | { kind: 'b2b'; contractId: number };
export const unionInput = defineSaga<KindInput>('t9', { version: 1 })
  .step('audit', { execute: async () => {} })
  .step('route', {
    execute: async ({ context }) =>
      context.kind === 'retail' ? { target: context.sku } : { target: String(context.contractId) },
  })
  .step('use', {
    execute: async ({ context }) => {
      const target: string = context.target;
      if (context.kind === 'b2b') {
        const contractId: number = context.contractId;
        // @ts-expect-error the b2b variant has no sku
        void context.sku;
        return { out: `${target}:${contractId}` };
      }
      return { out: `${target}:${context.sku}` };
    },
  })
  .build();

// A participant reply and a context patch are interfaces (DTO), not a Record.
interface ChargeDto {
  chargeId: string;
  amountCents: number;
}
interface AmountPatch {
  amount: number;
}
declare const meta: SagaCommandMeta;
declare const charge: ChargeDto;
declare const amountPatch: AmountPatch;
export const replyDto = sagaReplyMessage(sagaReplyOf(meta, { ok: true, data: charge }));
export const patchDto = async (): Promise<void> => {
  await admin.retry('id', 'n', { contextPatch: amountPatch });
  // @ts-expect-error a context patch is an object, not a string
  await admin.retry('id', 'n', { contextPatch: 'amount=1' });
};

// A step output is a dictionary: the previous context fields are not erased in the type.
export const dictionary = defineSaga<{ orderId: string }>('t10', { version: 1 })
  .step('prices', { execute: async (): Promise<Record<string, number>> => ({ a: 1 }) })
  .step('use', {
    execute: async ({ context }) => {
      const orderId: string = context.orderId;
      return { orderId };
    },
  })
  .build();
