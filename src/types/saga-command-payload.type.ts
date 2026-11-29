import type { SagaPhase } from './saga-phase.type';

/**
 * The payload of the saga's own events (`saga.command`, `saga.timer`): which step,
 * which phase, which attempt and which generation of the instance waits for this message.
 * `commandId` is the event id and the inbox key.
 */
export interface SagaCommandPayload {
  readonly commandId: string;
  readonly sagaId: string;
  readonly generation: number;
  readonly phase: SagaPhase;
  readonly stepIndex: number;
  readonly attempt: number;
}
