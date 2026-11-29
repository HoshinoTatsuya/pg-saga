import type { SagaPhase } from './saga-phase.type';

/**
 * What distinguishes saga messages: the instance, its incarnation, generation, phase,
 * step, attempt. `incarnation` is the instance incarnation (a random integer at
 * start): a saga id can be taken again after `prune`, and without it the first
 * command of a new instance would coincide with a command of the previous one: the outbox would consider
 * it a duplicate, the inbox already handled, and the saga would never move. `null` is
 * the id format without an incarnation: that is how an instance of version 0.1.0 issues them.
 */
export interface SagaMessageKey {
  readonly sagaId: string;
  readonly incarnation: number | null;
  readonly generation: number;
  readonly phase: SagaPhase;
  readonly stepIndex: number;
  readonly attempt: number;
}
