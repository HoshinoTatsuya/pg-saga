import type { SagaStatus } from './saga-status.type';

/**
 * A manual repair hook: called AFTER commit (an action that rolled back does not
 * count); a hook failure is swallowed: observation does not break the repair.
 */
export interface SagaAdminMetrics {
  manualRetry?(event: {
    readonly saga: string;
    readonly sagaId: string;
    /** The state before the retry: `stuck`, `blocked` or an active one (stalled, `stalledForMs`). */
    readonly from: SagaStatus;
    /** A retry of a stalled active one (`stalledForMs`), not of a stuck or stopped one. */
    readonly stalled: boolean;
    readonly contextPatched: boolean;
  }): void;
  manualResolve?(event: { readonly saga: string; readonly sagaId: string }): void;
}
