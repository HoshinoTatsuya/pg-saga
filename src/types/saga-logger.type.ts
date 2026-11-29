/** Where the orchestrator writes warnings (a metrics hook failure and so on). */
export interface SagaLogger {
  warn(message: string): void;
}
