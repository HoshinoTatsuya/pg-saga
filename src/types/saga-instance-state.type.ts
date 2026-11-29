import type { SagaInstance } from './saga-instance.type';

/** The mutable part of an instance: what a transition writes entirely. */
export type SagaInstanceState = Pick<
  SagaInstance,
  'status' | 'stepIndex' | 'attempt' | 'generation' | 'context' | 'failure' | 'lastError' | 'finishedAt'
>;
