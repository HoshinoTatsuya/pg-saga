import type { SagaInstance } from '../types/saga-instance.type';

/**
 * The transition time: the `now` clock taken AFTER the instance row lock, and
 * no earlier than its last move. Taken before waiting for the row (the step that held
 * it ran for seconds) or on a replica with a lagging clock, it would move
 * `updated_at` and the journal back, and both the stalled report and the snapshot would count idle time
 * from a moment that never happened.
 */
export const sagaTimeAfter = (now: Date, instance: Pick<SagaInstance, 'updatedAt'>): Date =>
  now.getTime() < instance.updatedAt.getTime() ? new Date(instance.updatedAt.getTime()) : now;
