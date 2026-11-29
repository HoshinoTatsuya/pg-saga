/** A command to a remote participant: an outbox event the relay will deliver. */
export interface SagaRemoteCommand {
  /** The outbox event type: the delivery port picks the participant by it. */
  readonly eventType: string;
  /** The command data (JSON); the participant gets it in `data` of the parsed command. */
  readonly payload: unknown;
  /**
   * The event `aggregate_type`: the participant in the outbox FIFO per aggregate (`aggregate_id`
   * is the instance id). By default `saga-remote:<step number>`: the commands of one
   * step go in order and do not hold up commands to other participants. An own type is one
   * queue for all commands of the instance with this type: the execution and compensation of a
   * step need one type, different participants need different ones; not `saga` (the aggregate of the
   * saga's own commands: a command to a participant that is down would hold them up).
   */
  readonly aggregateType?: string;
  /** Event headers (only with the `headers` option of the outbox). */
  readonly headers?: Readonly<Record<string, string>>;
}
