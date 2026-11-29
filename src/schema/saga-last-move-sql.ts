/**
 * The last move of an instance is the later of "moved" and "waits until": one waiting for a retry
 * pause or a reply timer is not stalled until the due time comes. One expression for the
 * index (`instancesMoveIdx`) and for the stalled queries (`SagaStore.list`,
 * `idleActive`): the planner uses an expression index only if it is the same.
 */
export const SAGA_LAST_MOVE_SQL = 'GREATEST("updated_at", COALESCE("wake_at", "updated_at"))';
