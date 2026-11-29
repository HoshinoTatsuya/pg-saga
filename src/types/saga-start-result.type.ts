import type { SagaStatus } from './saga-status.type';

/** The `start` result: `false` means an instance with this id already exists (a repeated start does nothing). */
export interface SagaStartResult {
  readonly started: boolean;
  /**
   * `started: false`: who holds the id: the same saga and version (a repeated start) or
   * another one (the id is taken by a foreign process). Absent: the instance is already gone (a race with prune).
   */
  readonly existing?: { readonly name: string; readonly version: number; readonly status: SagaStatus };
}
