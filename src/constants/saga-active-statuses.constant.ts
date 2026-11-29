import { deepFreeze } from '../deep-freeze';
import type { SagaStatus } from '../types/saga-status.type';

/** States in which an instance moves and waits for saga messages. */
export const SAGA_ACTIVE_STATUSES: readonly SagaStatus[] = ['running', 'compensating'];

deepFreeze(SAGA_ACTIVE_STATUSES);
