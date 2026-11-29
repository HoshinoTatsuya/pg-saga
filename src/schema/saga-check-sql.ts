import { SAGA_PHASE } from '../constants/saga-phase.constant';
import { SAGA_STATUS } from '../constants/saga-status.constant';

/**
 * The CHECK expressions of the saga tables, shared by the DDL (`sagaTablesSql`), the drizzle schema
 * (`defineSagaTables`) and the upgrade of existing tables (`sagaUpgradeSql`).
 * The values come from the package dictionaries (`SAGA_STATUS`, `SAGA_PHASE`), not from a list
 * next to them: a new status gets into the constraint by itself.
 */
export const SAGA_CHECK_SQL = {
  /** Instance: a known status, the step from zero, the attempt from one, the generation from zero. */
  instancesState: `"status" IN (${Object.values(SAGA_STATUS)
    .map((value) => `'${value}'`)
    .join(', ')}) AND "step_index" >= 0 AND "attempt" >= 1 AND "generation" >= 0`,
  /** Journal: the phase is a known one or absent altogether (a start, a manual repair). */
  journalPhase: `"phase" IS NULL OR "phase" IN (${Object.values(SAGA_PHASE)
    .map((value) => `'${value}'`)
    .join(', ')})`,
} as const;
