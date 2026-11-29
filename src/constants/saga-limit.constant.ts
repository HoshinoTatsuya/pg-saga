import { deepFreeze } from '../deep-freeze';

/** Column widths: checked before writing, not by a server refusal in the middle of a transaction. */
export const SAGA_LIMIT = {
  /** `saga_instances.id` and `saga_journal.saga_id` are varchar(128). */
  idLength: 128,
  /** The row ceiling of one snapshot (`list`, reports): more would be a full table scan from the CLI. */
  listLimit: 10_000,
  /** The saga name and the step name are varchar(64). */
  nameLength: 64,
  /** A Postgres object name is 63 bytes, the server silently truncates longer ones. */
  identifierBytes: 63,
  /** An int4 integer: the version, attempts, the generation. */
  int4Max: 2_147_483_647,
  /** The ceiling of API and CLI durations (idle threshold, snapshot window, prune cutoff), ms: ten years. */
  durationMaxMs: 3_650 * 24 * 60 * 60 * 1_000,
} as const;

deepFreeze(SAGA_LIMIT);
