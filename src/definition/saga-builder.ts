import { integer } from '../config/config-integer';
import { sagaName } from '../config/config-name';
import { resolveRetry } from '../config/resolve-retry';
import { SAGA_DEFAULTS } from '../constants/saga-defaults.constant';
import { SagaConfigError } from '../errors/saga-config.error';
import { sagaValueText } from '../runtime/saga-value-text';
import type { SagaContextMerge } from '../types/saga-context-merge.type';
import type { SagaDefinition } from '../types/saga-definition.type';
import type { SagaLocalStepSpec } from '../types/saga-local-step-spec.type';
import type { SagaRemoteStepSpec } from '../types/saga-remote-step-spec.type';
import type { SagaRetryOptions } from '../types/saga-retry-options.type';
import type { SagaStep } from '../types/saga-step.type';
import type { SagaStepOutput } from '../types/saga-step-output.type';

/**
 * The definition builder: every step returns a NEW builder whose
 * context is the previous one plus the step output. The next step sees in `context` the fields
 * of all previous ones, and accessing a field no step provides does not
 * compile. The builder is immutable: a branch from a shared prefix does not spoil
 * its sibling.
 */
export class SagaBuilder<Input extends object, Ctx extends object> {
  public constructor(
    private readonly _name: string,
    private readonly _version: number,
    private readonly _steps: readonly SagaStep[],
  ) {}

  /** A local step: runs in the saga progress transaction. */
  // biome-ignore lint/suspicious/noConfusingVoidType: a step without output is declared `async () => {}`, which is Promise<void>, not Promise<undefined>
  public step<Out extends object | void = void>(
    name: string,
    spec: SagaLocalStepSpec<Ctx, Out>,
  ): SagaBuilder<Input, SagaContextMerge<Ctx, SagaStepOutput<Out>>> {
    if (typeof spec?.execute !== 'function') {
      throw new SagaConfigError(`step ${sagaValueText(name)}`, 'an execute function is required');
    }
    if (spec.compensate !== undefined && typeof spec.compensate !== 'function') {
      throw new SagaConfigError(`step ${sagaValueText(name)}`, 'compensate must be a function');
    }
    return this._with({
      name: this._stepName(name),
      kind: 'local',
      execute: spec.execute as SagaStep['execute'],
      compensate: (spec.compensate ?? null) as SagaStep['compensate'],
      command: null,
      compensation: null,
      ...this._retries(name, spec),
      // Without its own ceiling, the default ceiling applies, not "no ceiling": a step
      // longer than the relay delivery would otherwise silently freeze the instance.
      timeoutMs:
        spec.timeoutMs === undefined
          ? SAGA_DEFAULTS.localStepTimeoutMs
          : integer(`step ${name}.timeoutMs`, spec.timeoutMs, 1),
    });
  }

  /** A remote step: a command to a participant through the outbox, the reply via `handleReply`. */
  public remoteStep<Out extends object = Record<never, never>>(
    name: string,
    spec: SagaRemoteStepSpec<Ctx, Out>,
  ): SagaBuilder<Input, SagaContextMerge<Ctx, Out>> {
    if (typeof spec?.command !== 'function') {
      throw new SagaConfigError(`remoteStep ${sagaValueText(name)}`, 'a command function is required');
    }
    if (spec.compensation !== undefined && typeof spec.compensation !== 'function') {
      throw new SagaConfigError(`remoteStep ${sagaValueText(name)}`, 'compensation must be a function');
    }
    return this._with({
      name: this._stepName(name),
      kind: 'remote',
      execute: null,
      compensate: null,
      command: spec.command as SagaStep['command'],
      compensation: (spec.compensation ?? null) as SagaStep['compensation'],
      ...this._retries(name, spec),
      timeoutMs: integer(`remoteStep ${name}.timeoutMs`, spec.timeoutMs, 1),
    });
  }

  public build(): SagaDefinition<Input, Ctx> {
    if (this._steps.length === 0) {
      throw new SagaConfigError(`saga ${this._name}`, 'there are no steps');
    }
    return Object.freeze({
      name: this._name,
      version: this._version,
      steps: Object.freeze([...this._steps]),
    });
  }

  private _stepName(name: unknown): string {
    const checked = sagaName('step', name);
    if (this._steps.some((step) => step.name === checked)) {
      throw new SagaConfigError(`step ${checked}`, `saga ${this._name} already has a step with this name`);
    }
    return checked;
  }

  private _retries(
    name: string,
    spec: { readonly retry?: SagaRetryOptions; readonly compensationRetry?: SagaRetryOptions },
  ): Pick<SagaStep, 'retry' | 'compensationRetry'> {
    return {
      retry: resolveRetry(`step ${name}.retry`, spec.retry, SAGA_DEFAULTS.stepRetry),
      compensationRetry: resolveRetry(
        `step ${name}.compensationRetry`,
        spec.compensationRetry,
        SAGA_DEFAULTS.compensationRetry,
      ),
    };
  }

  private _with<Next extends object>(step: SagaStep): SagaBuilder<Input, Next> {
    return new SagaBuilder<Input, Next>(this._name, this._version, [...this._steps, Object.freeze(step)]);
  }
}
