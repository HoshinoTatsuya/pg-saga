/** The outbox event types the saga uses to move itself (`SAGA_EVENT_TYPE`). */
export interface SagaEventTypes {
  readonly command: string;
  readonly timer: string;
  readonly reply: string;
}
