/**
 * The transition time in two senses. `at` is the mark (`updated_at`, the journal,
 * `finished_at`, durations): the clock AFTER the row lock and no earlier than
 * the last move of the instance (`sagaTimeAfter`), so that the lagging clock of a replica
 * does not move it back. `own` is the process's own clock: DUE TIMES are counted from it
 * (creating and delivering a command, a retry pause, a reply timer, `wake_at`). Clamping
 * the due times would carry the clock of a replica that ran ahead into the commands of a correct one: those
 * would wait until real time caught up with the foreign clock.
 */
export interface SagaMoment {
  readonly at: Date;
  readonly own: Date;
}
