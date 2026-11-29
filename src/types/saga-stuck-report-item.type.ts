import type { SagaStatus } from './saga-status.type';

/** A stuck instance in the report (`SagaAdmin.stuckReport`). */
export interface SagaStuckReportItem {
  readonly id: string;
  readonly saga: string;
  readonly version: number;
  /** The step whose compensation exhausted its retries. */
  /** `stuck` in the stuck report; `running`/`compensating` in the stalled report. */
  readonly status: SagaStatus;
  readonly step: string;
  readonly attempt: number;
  readonly failure: string | null;
  readonly lastError: string | null;
  readonly stuckForMs: number;
}
