import type { SagaEventTypes } from './saga-event-types.type';
import type { SagaIndexNames } from './saga-index-names.type';

/** Tables and event types for `sagaUpgradeSql`. */
export interface SagaUpgradeSqlOptions {
  /** The saga instances table. */
  readonly instances: string;
  /** The saga journal: its phase CHECK is upgraded too. */
  readonly journal: string;
  /** Own index and constraint names, the same as for `sagaTablesSql`. */
  readonly indexNames?: Partial<SagaIndexNames>;
  /** The outbox table the orchestrator writes to. */
  readonly outbox: string;
  /** The schema of the saga tables (`search_path` by default). */
  readonly schema?: string;
  /** The outbox schema; `schema` by default. */
  readonly outboxSchema?: string;
  /** Own orchestrator event types (`deps.eventTypes`), if set. */
  readonly eventTypes?: Partial<SagaEventTypes>;
  /**
   * An outbox with time WITHOUT a zone (`OUTBOX_TIMESTAMP.naiveLocal`): the time zone of the process
   * that writes it (`Europe/Moscow`). Without it the outbox time is treated as
   * `timestamp with time zone`: for a column without a zone Postgres then interprets
   * its value in the SESSION time zone, and the due time shifts by the zone difference.
   */
  readonly outboxNaiveTimeZone?: string;
}
