/**
 * Index and constraint names of the saga tables (`SagaTablesOptions.indexNames`).
 * One not given is derived from the table name (`<instances>_pkey`,
 * `<instances>_status_updated_idx`, `<instances>_created_idx`,
 * `<instances>_status_move_idx`, `<instances>_state_check`, `<journal>_pkey`,
 * `<journal>_saga_id_fkey`, `<journal>_saga_idx`, `<journal>_phase_check`).
 */
export interface SagaIndexNames {
  /** The instances primary key (the constraint and its index). */
  readonly instancesPkey: string;
  /** The instances index on `(status, updated_at)`. */
  readonly instancesStatusIdx: string;
  /** The instances index on `created_at`. */
  readonly instancesCreatedIdx: string;
  /** The instances index on `(status, last move, id)`: the stalled queries and the watch. */
  readonly instancesMoveIdx: string;
  /** The instances CHECK: status, `step_index >= 0`, `attempt >= 1`, `generation >= 0`. */
  readonly instancesStateCheck: string;
  /** The journal primary key (the constraint and its index). */
  readonly journalPkey: string;
  /** The journal foreign key to the instance. */
  readonly journalSagaFkey: string;
  /** The journal index on `(saga_id, id)`. */
  readonly journalSagaIdx: string;
  /** The journal CHECK: a known phase or NULL. */
  readonly journalPhaseCheck: string;
}
