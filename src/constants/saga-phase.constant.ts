import { deepFreeze } from '../deep-freeze';

/** The command phase: executing a step or compensating it. */
export const SAGA_PHASE = {
  execute: 'execute',
  compensate: 'compensate',
} as const;

deepFreeze(SAGA_PHASE);
