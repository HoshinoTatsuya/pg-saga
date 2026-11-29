import { deepFreeze } from '../deep-freeze';

/**
 * The outbox event types the saga uses to move itself (by default):
 * a step command, a step timer and a participant reply written to the same outbox.
 * Custom ones come with the orchestrator `eventTypes` option (two independent saga groups in one
 * database need different types and a different inbox `consumer`).
 */
export const SAGA_EVENT_TYPE = {
  command: 'saga.command',
  timer: 'saga.timer',
  reply: 'saga.reply',
} as const;

deepFreeze(SAGA_EVENT_TYPE);
