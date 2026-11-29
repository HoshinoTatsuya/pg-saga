import { deepFreeze } from '../deep-freeze';

/** The outcome in a remote participant reply. */
export const SAGA_REPLY_OUTCOME = {
  ok: 'ok',
  failed: 'failed',
} as const;

deepFreeze(SAGA_REPLY_OUTCOME);
