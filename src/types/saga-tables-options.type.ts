import type { SagaIndexNames } from './saga-index-names.type';

/** The table shape (`defineSagaTables`, `sagaTablesSql`). */
export interface SagaTablesOptions {
  /** Saga instances. */
  readonly instances: string;
  /** The step journal. */
  readonly journal: string;
  /** The table schema (the connection `search_path` by default); the same as `SagaTableNames.schema`. */
  readonly schema?: string;
  /**
   * Own index and constraint names: the derived name of a long table is
   * longer than 63 bytes (refused: Postgres would silently truncate it) or does not follow
   * the project convention. Those not given are derived.
   */
  readonly indexNames?: Partial<SagaIndexNames>;
}
