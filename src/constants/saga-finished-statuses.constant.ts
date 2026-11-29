import { deepFreeze } from '../deep-freeze';
import type { SagaStatus } from '../types/saga-status.type';

/** Final states: the instance no longer moves, it can be deleted by age. */
export const SAGA_FINISHED_STATUSES: readonly SagaStatus[] = ['completed', 'compensated', 'resolved'];

deepFreeze(SAGA_FINISHED_STATUSES);
