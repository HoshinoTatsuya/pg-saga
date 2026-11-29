import type { SagaStatus } from './saga-status.type';

/** A filter of the instance list (`SagaAdmin.list`); ordered by the last move, oldest first. */
export interface SagaListFilter {
  readonly status?: SagaStatus;
  /** Any of the statuses (together with `status`, the intersection). */
  readonly statuses?: readonly SagaStatus[];
  /**
   * Have not moved since this moment: the last move (the later of `updated_at`
   * and `wake_at`, the due time until which the instance normally waits for a retry pause or a
   * reply timer) is earlier than `updatedBefore`.
   */
  readonly updatedBefore?: Date;
  readonly saga?: string;
  /** No more than this; 100 by default. */
  readonly limit?: number;
}
