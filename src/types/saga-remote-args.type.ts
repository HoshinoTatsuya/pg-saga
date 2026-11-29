/** What the command builder of a remote step receives. */
export interface SagaRemoteArgs<Ctx> {
  readonly context: Readonly<Ctx>;
  readonly sagaId: string;
  /** The idempotency key of the step at the participant, the same in all attempts (see `SagaStepArgs.stepKey`). */
  readonly stepKey: string;
  /**
   * The EXECUTION key of the step (in the execution phase it equals `stepKey`): the compensation
   * builder passes it to the participant so that the cancellation finds the operation whose outcome
   * the orchestrator does not know (a reply timeout).
   */
  readonly executeStepKey: string;
  readonly attempt: number;
}
