/** The saga table names at runtime (`[a-z_][a-z0-9_]*`). */
export interface SagaTableNames {
  readonly instances: string;
  readonly journal: string;
  /** The schema; not set means the connection `search_path`. */
  readonly schema?: string;
}
