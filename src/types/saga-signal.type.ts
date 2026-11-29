import type { SagaMetrics } from './saga-metrics.type';

/** A metrics hook call deferred until the transition transaction commits. */
export type SagaSignal = {
  [K in keyof SagaMetrics]-?: {
    readonly kind: K;
    readonly event: Parameters<NonNullable<SagaMetrics[K]>>[0];
  };
}[keyof SagaMetrics];
