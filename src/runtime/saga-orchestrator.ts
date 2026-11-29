import { randomInt } from 'node:crypto';

import type { NewOutboxMessage, OutboxHandler, OutboxTransaction } from '@hoshinotatsuya/outbox';
import { sql } from 'drizzle-orm';

import { sagaDate } from '../config/config-date';
import { integer } from '../config/config-integer';
import { sagaName } from '../config/config-name';
import { SAGA_ACTIVE_STATUSES } from '../constants/saga-active-statuses.constant';
import { SAGA_AGGREGATE_TYPE } from '../constants/saga-aggregate-type.constant';
import { SAGA_DEFAULTS } from '../constants/saga-defaults.constant';
import { SAGA_EVENT_TYPE } from '../constants/saga-event-type.constant';
import { SAGA_HANDLED } from '../constants/saga-handled.constant';
import { SAGA_JOURNAL_EVENT } from '../constants/saga-journal-event.constant';
import { SAGA_LIMIT } from '../constants/saga-limit.constant';
import { SAGA_PHASE } from '../constants/saga-phase.constant';
import { SAGA_REPLY_OUTCOME } from '../constants/saga-reply-outcome.constant';
import { SAGA_STATUS } from '../constants/saga-status.constant';
import { SagaConfigError } from '../errors/saga-config.error';
import { SagaDefinitionUnavailableError } from '../errors/saga-definition-unavailable.error';
import { SagaPayloadError } from '../errors/saga-payload.error';
import { SagaStepRejectedError } from '../errors/saga-step-rejected.error';
import { SagaStepTimeoutError } from '../errors/saga-step-timeout.error';
import { parseSagaReply } from '../remote/parse-saga-reply';
import { sagaQuery } from '../store/saga-query';
import { SagaStore } from '../store/saga-store';
import type { SagaCommandDraft } from '../types/saga-command-draft.type';
import type { SagaCommandMeta } from '../types/saga-command-meta.type';
import type { SagaCommandPayload } from '../types/saga-command-payload.type';
import type { SagaContext } from '../types/saga-context.type';
import type { SagaDefinition } from '../types/saga-definition.type';
import type { SagaEventTypes } from '../types/saga-event-types.type';
import type { SagaHandled } from '../types/saga-handled.type';
import type { SagaInstance } from '../types/saga-instance.type';
import type { SagaLogger } from '../types/saga-logger.type';
import type { SagaMoment } from '../types/saga-moment.type';
import type { SagaOrchestratorDeps } from '../types/saga-orchestrator-deps.type';
import type { SagaRemoteCommand } from '../types/saga-remote-command.type';
import type { SagaSignal } from '../types/saga-signal.type';
import type { SagaStartResult } from '../types/saga-start-result.type';
import type { SagaStep } from '../types/saga-step.type';
import type { SagaTransactionRunner } from '../types/saga-transaction-runner.type';
import type { SagaTransition } from '../types/saga-transition.type';
import { parseSagaCommandPayload } from './parse-saga-command-payload';
import { raceSignal } from './race-signal';
import { sagaAggregateAheadMs } from './saga-aggregate-ahead-ms';
import { sagaEnqueueRejected } from './saga-enqueue-rejected';
import { sagaErrorText } from './saga-error-text';
import { sagaFencedTransaction } from './saga-fenced-transaction';
import { sagaFrozenContext } from './saga-frozen-context';
import { sagaLateReply } from './saga-late-reply';
import { sagaMessageBelongs } from './saga-message-belongs';
import { sagaMessageId } from './saga-message-id';
import { sagaOutput } from './saga-output';
import { sagaRemoteAggregateType } from './saga-remote-aggregate-type';
import { sagaRunnerLimits } from './saga-runner-limits';
import { SagaStepFailure } from './saga-step-failure';
import { sagaStepKey } from './saga-step-key';
import { sagaTimeAfter } from './saga-time-after';
import { sagaTransactionRunner } from './saga-transaction-runner';
import { SagaTransitions } from './saga-transitions';
import { sagaValueText } from './saga-value-text';

/**
 * A saga orchestrator on Postgres on top of the outbox.
 *
 * Every saga message (a step command, a timer, a participant reply) is handled by
 * ONE transaction: the inbox mark (the message is applied once) →
 * the instance row lock `FOR UPDATE` (one executor per instance;
 * the second one waits and reads the already moved state) → a check that the instance
 * waits for exactly this message (step, phase, attempt, generation, and incarnation:
 * the message id is derived from the moment the instance was created) → the step → the new
 * state, the journal and the next command in the outbox. The transition time is taken
 * AFTER the row lock. The effects of a local step,
 * the record of it and the next command commit together or do not commit
 * at all.
 *
 * A failure of the step itself rolls back its transaction and is recorded by a second one:
 * a retry with a pause or compensations of the finished steps in reverse order;
 * a compensation that exhausted its retries becomes `stuck` (manual repair, `SagaAdmin`).
 * An infrastructure failure (a break, an unknown COMMIT outcome, a lock) goes
 * out: the outbox retries the delivery, and the inbox and the wait check do not let
 * it be applied twice.
 */
export class SagaOrchestrator {
  public readonly eventTypes: SagaEventTypes;

  private readonly _store: SagaStore;

  private readonly _transaction: SagaTransactionRunner;

  private readonly _consumer: string;

  private readonly _clock: () => Date;

  private readonly _random: () => number;

  private readonly _logger: SagaLogger;

  private readonly _definitions = new Map<string, Map<number, SagaDefinition>>();

  /**
   * The relay delivery ceiling comes from the settings of the outbox store the relay is
   * built over (`OutboxRelay` takes it from the same place): a copy of the default value
   * would drift from the configured relay.
   */
  private readonly _deliveryTimeoutMs: number;

  /**
   * Waiting for the instance row in the orchestrator's own transaction (without
   * `deps.transaction`) and in an own wrapper whose ceilings the package does not know.
   * The `sagaTransactionRunner` runner brings its own (`sagaRunnerLimits`).
   */
  private readonly _lockTimeoutMs: number;

  public constructor(private readonly _deps: SagaOrchestratorDeps) {
    this._store = new SagaStore(_deps.tables);
    const config = (_deps.outbox as { config?: SagaOrchestratorDeps['outbox']['config'] } | undefined)
      ?.config;
    this._deliveryTimeoutMs = integer('outbox.config.deliveryTimeoutMs', config?.deliveryTimeoutMs, 1);
    // A non-number (NaN, -1, 1.5) would pass register (a budget check against NaN always
    // "fits"), and the first delivery would fail on the server until DEAD.
    this._lockTimeoutMs = integer('lockTimeoutMs', _deps.lockTimeoutMs ?? SAGA_DEFAULTS.lockTimeoutMs, 1);
    // The transaction idle time is up to the delivery ceiling: a legitimate local step
    // (`register` keeps it shorter than the ceiling) is not cut by it, and a session
    // abandoned by the client in a frozen network releases the instance row.
    this._transaction =
      _deps.transaction ??
      sagaTransactionRunner(_deps.db, {
        lockTimeoutMs: this._lockTimeoutMs,
        idleInTransactionTimeoutMs: this._deliveryTimeoutMs,
      });
    this._consumer = _deps.consumer ?? SAGA_DEFAULTS.consumer;
    this._clock = _deps.clock ?? ((): Date => new Date());
    this._random = _deps.random ?? ((): number => Math.random());
    this._logger = _deps.logger ?? { warn: (message) => console.warn(message) };
    this.eventTypes = Object.freeze({ ...SAGA_EVENT_TYPE, ..._deps.eventTypes });
    if (new Set(Object.values(this.eventTypes)).size !== 3) {
      throw new SagaConfigError('eventTypes', 'the command, timer and reply types must differ');
    }
    for (const [kind, eventType] of Object.entries(this.eventTypes)) {
      // The outbox event_type is varchar(64). A longer one or one with merging (the outbox
      // refuses an event with an id for such a type) means a failure to write every command,
      // timer or reply: a frozen instance instead of a refusal at startup.
      sagaName(`eventTypes.${kind}`, eventType);
      if (config?.coalescing?.rules?.[eventType] !== undefined) {
        throw new SagaConfigError(
          `eventTypes.${kind}`,
          `type ${eventType} has a merge rule in the outbox: saga events come with their own id and are not subject to merging`,
        );
      }
    }
  }

  /**
   * Register a definition. There can be several versions of one saga:
   * an instance finishes on the one it started with. The same version a second time is
   * refused (a silent replacement would be visible only through broken instances).
   */
  public register(definition: SagaDefinition<object, object>): this {
    const versions = this._definitions.get(definition.name) ?? new Map<number, SagaDefinition>();
    if (versions.has(definition.version)) {
      throw new SagaConfigError(
        'definition',
        `saga ${definition.name} version ${definition.version} is already registered`,
      );
    }
    SagaOrchestrator._checkShape(definition as SagaDefinition);
    this._checkDelivery(definition as SagaDefinition);
    versions.set(definition.version, definition as SagaDefinition);
    this._definitions.set(definition.name, versions);
    return this;
  }

  /**
   * Subscribe the command, timer and reply handlers (usually the `OutboxHandlers`
   * of a relay built over the same outbox store as `deps.outbox`).
   */
  public registerHandlers(target: { register(eventType: string, handler: OutboxHandler): unknown }): void {
    for (const eventType of Object.values(this.eventTypes)) {
      target.register(eventType, async (payload, _delivery, context) => {
        await this.handle(eventType, payload, context?.signal);
      });
    }
  }

  /**
   * Start an instance in THE CALLER'S TRANSACTION: the instance and the first command
   * appear together with the caller's write or do not appear at all. A repeat with the same
   * `id` does nothing (`started: false`). `now` is the creation moment
   * (`created_at`, the journal); the first command due time is by the orchestrator clock.
   */
  public async start<Input extends object>(
    tx: OutboxTransaction,
    definition: SagaDefinition<Input, object>,
    args: { readonly id: string; readonly input: Input },
    now: Date = this._clock(),
  ): Promise<SagaStartResult> {
    if (typeof (tx as { rollback?: unknown } | null)?.rollback !== 'function') {
      throw new TypeError(
        "pg-saga: start requires the caller's TRANSACTION, but got a database without rollback()",
      );
    }
    if (this._definitions.get(definition.name)?.get(definition.version) !== definition) {
      throw new SagaConfigError(
        'definition',
        `saga ${definition.name} version ${definition.version} is not registered in the orchestrator (register)`,
      );
    }
    const { id } = args;
    if (
      typeof id !== 'string' ||
      id.length === 0 ||
      id.length > SAGA_LIMIT.idLength ||
      id.includes('\u0000') ||
      !id.isWellFormed()
    ) {
      // NUL and a lone surrogate mean a server refusal in the middle of the caller's transaction.
      throw new SagaConfigError(
        'id',
        `a non-empty string of up to ${SAGA_LIMIT.idLength} characters without NUL and lone surrogates`,
      );
    }
    const input: unknown = args.input;
    if (typeof input !== 'object' || input === null || Array.isArray(input)) {
      // null does not silently become an empty context: the input is an object.
      throw new SagaConfigError(
        'input',
        `the saga input must be an object, got ${input === null ? 'null' : typeof input}`,
      );
    }
    sagaDate('now', now);
    const context = sagaOutput(`start of ${definition.name}`, input);
    // The incarnation is random, not the start moment: the same id after `prune` with
    // the same clock (a frozen test clock, `now` from the event time) would otherwise
    // give the same message ids: the outbox and the inbox would consider the first command
    // a duplicate, and the saga would never move. Not `deps.random`: it is replaced
    // with a constant for a predictable retry pause.
    const incarnation = randomInt(0, 2 ** 48 - 1);
    const started = await this._store.insert(
      tx,
      {
        id,
        name: definition.name,
        version: definition.version,
        steps: definition.steps.map((s) => s.name),
        incarnation,
        context,
      },
      now,
    );
    if (!started) {
      const existing = await this._store.get(tx, id);
      return existing === null
        ? { started: false }
        : {
            started: false,
            existing: { name: existing.name, version: existing.version, status: existing.status },
          };
    }
    await this._store.append(
      tx,
      id,
      [
        {
          event: SAGA_JOURNAL_EVENT.sagaStarted,
          phase: null,
          stepIndex: null,
          step: null,
          attempt: null,
          generation: 0,
          detail: `version ${definition.version}`,
        },
      ],
      now,
    );
    await this._enqueueCommand(
      tx,
      { id, incarnation },
      { phase: SAGA_PHASE.execute, stepIndex: 0, attempt: 1, generation: 0, delayMs: null },
      null,
      this._clock(),
    );
    return { started: true };
  }

  /**
   * Cancel a RUNNING saga in THE CALLER'S TRANSACTION (an order cancellation and so on):
   * a new generation (the in-flight command, timer and late reply are no longer
   * applied) and compensations of the executed steps in reverse order; the current
   * remote step (the command may have been sent) is compensated too. Not `running`
   * (already rolling back, finished, stuck): does nothing and reports the
   * state. There is no metrics hook in the caller's transaction (it may
   * roll back); the `compensated` hook is called by the orchestrator after its own commit,
   * also when there was nothing to compensate (the cancellation writes it a notification).
   * `at` is the transition mark (the journal, `updated_at`); by default the orchestrator
   * clock AFTER the row lock. Command due times are always by the orchestrator
   * clock.
   */
  public async cancel(
    tx: OutboxTransaction,
    id: string,
    reason: string,
    at?: Date,
  ): Promise<{ readonly cancelled: boolean; readonly status: SagaInstance['status'] | null }> {
    if (typeof (tx as { rollback?: unknown } | null)?.rollback !== 'function') {
      throw new TypeError(
        "pg-saga: cancel requires the caller's TRANSACTION, but got a database without rollback()",
      );
    }
    if (typeof reason !== 'string' || reason.trim().length === 0) {
      throw new SagaConfigError('reason', 'the cancellation reason is required');
    }
    if (at !== undefined) {
      sagaDate('at', at);
    }
    const instance = await this._store.lock(tx, id);
    if (instance === null || instance.status !== SAGA_STATUS.running) {
      return { cancelled: false, status: instance?.status ?? null };
    }
    // The new generation is int4: refused before the write, not by a server refusal in the middle of the caller's transaction.
    integer('generation', instance.generation + 1, 1);
    // The time is taken after waiting for the row: the step that held it could have run for seconds.
    const moment = this._momentAfter(instance);
    // The own mark is also no earlier than the last move: otherwise updated_at and
    // the journal would go back, and finished_at would be earlier than created_at.
    const time = at === undefined ? moment : { at: sagaTimeAfter(at, instance), own: moment.own };
    const definition = this._definitionOf(instance);
    const transition = SagaTransitions.cancel(definition, instance, reason, time.at);
    await this._apply(tx, instance, transition, time, []);
    return { cancelled: true, status: transition.state.status };
  }

  /**
   * Handle a saga message by the outbox event type. `signal` is the relay
   * delivery signal: by it a delivery abandoned by the relay is not recorded as a
   * step failure (the relay will retry it).
   */
  public async handle(eventType: string, payload: unknown, signal?: AbortSignal): Promise<SagaHandled> {
    switch (eventType) {
      case this.eventTypes.command:
        return await this._onCommand(parseSagaCommandPayload('command', payload), signal);
      case this.eventTypes.timer:
        return await this._onTimer(parseSagaCommandPayload('timer', payload));
      case this.eventTypes.reply:
        return await this.handleReply(payload);
      default:
        throw new SagaPayloadError(`event type ${eventType} does not belong to the saga`);
    }
  }

  /**
   * A reply of a remote participant (from its own transport or a reply event).
   * It is applied no more than once per command; a reply to an attempt that is no longer
   * awaited changes nothing. A success of an EARLIER attempt of the same step is accepted:
   * the step is done, and the participant's idempotency by `stepKey` cuts off its retry.
   */
  public async handleReply(payload: unknown): Promise<SagaHandled> {
    const reply = parseSagaReply(payload);
    return await this._inTransaction(reply.commandId, async (tx, signals) => {
      const instance = await this._lock(tx, reply.sagaId);
      if (instance === null) {
        return SAGA_HANDLED.stale;
      }
      if (!sagaMessageBelongs('remote', instance, reply)) {
        // A reply to a command this incarnation did not issue: a previous
        // instance with the same id (before prune) or a made-up id. Neither applied nor
        // written to the journal of the new instance.
        this._warn(
          `[pg-saga] reply ${reply.commandId} is not to a command of instance ${instance.id} (a previous incarnation?): stale`,
        );
        return SAGA_HANDLED.stale;
      }
      const time = this._momentAfter(instance);
      const now = time.at;
      const ok = reply.outcome === SAGA_REPLY_OUTCOME.ok;
      const awaited =
        SAGA_ACTIVE_STATUSES.includes(instance.status) &&
        reply.generation === instance.generation &&
        reply.phase === SagaTransitions.phaseOf(instance) &&
        reply.stepIndex === instance.stepIndex &&
        (reply.attempt === instance.attempt || (ok && reply.attempt < instance.attempt));
      if (!awaited) {
        // A late success is an event only if the participant has the effect and the saga
        // did not account for it (`sagaLateReply`): the journal decides this, not the status.
        const late = ok
          ? sagaLateReply(instance, reply, await this._store.stepFacts(tx, instance.id, reply))
          : null;
        if (late !== null) {
          await this._store.append(tx, instance.id, [late], now);
        }
        return SAGA_HANDLED.stale;
      }
      const definition = this._definitionOf(instance);
      const step = this._stepOf(definition, instance);
      if (step.kind !== 'remote') {
        // The step became local without a new version: the check by names does not see this,
        // and the reply will never apply. The reason and the metric are the same as for diverged
        // steps, not a faceless parse failure.
        throw new SagaDefinitionUnavailableError(
          instance.name,
          instance.version,
          `participant reply to step ${step.name}, which is local in the definition: the step kind was changed without a new version (instance ${instance.id})`,
        );
      }
      let output: SagaContext = {};
      let unusable: string | null = null;
      // A refusal that came after an attempt with an unknown outcome (a reply timeout):
      // the earlier attempt may have been done by the participant, so the step is compensated too.
      // Defence in depth: a participant idempotent by stepKey would have answered with a success.
      const uncertainBefore =
        !ok &&
        reply.phase === SAGA_PHASE.execute &&
        (await this._store.stepTimedOut(tx, instance.id, instance.stepIndex, instance.generation));
      if (ok && reply.phase === SAGA_PHASE.execute) {
        try {
          output = sagaOutput(`reply of ${step.name}`, reply.data);
        } catch (error) {
          if (!(error instanceof SagaPayloadError)) {
            throw error;
          }
          // The participant did the step, but the reply data cannot be saved: the outcome
          // is unknown for the saga: a refusal without retries, the step itself is compensated too.
          // Throwing here would repeat on every delivery of the reply until DEAD.
          unusable = sagaErrorText(error);
        }
      }
      const transition =
        unusable !== null
          ? SagaTransitions.failure(
              definition,
              instance,
              { error: unusable, retryable: false, uncertain: true, timedOut: false },
              now,
              this._random,
            )
          : ok
            ? SagaTransitions.success(definition, instance, output, now)
            : SagaTransitions.failure(
                definition,
                instance,
                {
                  error: reply.error ?? 'the participant replied with a refusal without a reason',
                  retryable: reply.retryable !== false,
                  uncertain: uncertainBefore,
                  timedOut: false,
                },
                now,
                this._random,
              );
      await this._apply(tx, instance, transition, time, signals);
      return ok && unusable === null ? SAGA_HANDLED.applied : SAGA_HANDLED.failureRecorded;
    });
  }

  private async _onCommand(
    command: SagaCommandPayload,
    signal: AbortSignal | undefined,
  ): Promise<SagaHandled> {
    try {
      return await this._inTransaction(command.commandId, async (tx, signals) => {
        const instance = await this._lock(tx, command.sagaId);
        if (instance !== null && this._isCancelNotice(instance, command)) {
          // The cancellation finished the saga itself (there was nothing to compensate) in
          // the caller's transaction: the hook runs here, after this one commits.
          signals.push({
            kind: 'compensated',
            event: { saga: instance.name, sagaId: instance.id, failure: instance.failure },
          });
          return SAGA_HANDLED.applied;
        }
        if (instance === null || !this._awaits(instance, command, 'command')) {
          this._warnForeign(instance, command, 'command');
          return SAGA_HANDLED.stale;
        }
        const definition = this._definitionOf(instance);
        const step = this._stepOf(definition, instance);
        if (step.kind === 'remote') {
          await this._dispatch(tx, instance, definition, step, command, this._momentAfter(instance));
          return SAGA_HANDLED.dispatched;
        }
        const output = await this._runLocal(tx, instance, step, signal);
        // The time AFTER the step: a step runs for seconds, and from this moment
        // `finished_at`, the saga duration and the pause until the next command are counted.
        const done = this._momentAfter(instance);
        await this._apply(
          tx,
          instance,
          SagaTransitions.success(definition, instance, output, done.at),
          done,
          signals,
        );
        return SAGA_HANDLED.applied;
      });
    } catch (error) {
      if (!(error instanceof SagaStepFailure)) {
        throw error;
      }
      return await this._recordFailure(command, error.reason);
    }
  }

  /**
   * A step failure is recorded by its own transaction, after the step transaction is rolled back (its effects
   * were rolled back together with it). The inbox mark of the command is set here: a redelivery
   * of the same command will not record the failure a second time.
   */
  private async _recordFailure(command: SagaCommandPayload, reason: unknown): Promise<SagaHandled> {
    return await this._inTransaction(command.commandId, async (tx, signals) => {
      const instance = await this._lock(tx, command.sagaId);
      // While the step transaction was rolling back, the instance could have moved (a cancellation,
      // a manual retry): there is nothing to apply the failure to.
      if (instance === null || !this._awaits(instance, command, 'command')) {
        return SAGA_HANDLED.stale;
      }
      // The retry pause counts from the failure moment, not from the step start: otherwise a step longer than
      // the pause (a 15 s timeout with a 1 s pause) would put the retry in the past, that is, at once.
      const time = this._momentAfter(instance);
      const definition = this._definitionOf(instance);
      const transition = SagaTransitions.failure(
        definition,
        instance,
        {
          error: sagaErrorText(reason),
          retryable: !SagaStepRejectedError.is(reason) && !(reason instanceof SagaPayloadError),
          uncertain: false,
          timedOut: reason instanceof SagaStepTimeoutError,
        },
        time.at,
        this._random,
      );
      await this._apply(tx, instance, transition, time, signals);
      return SAGA_HANDLED.failureRecorded;
    });
  }

  /** The timer of a remote step: the reply to this attempt did not come: a failure with an unknown outcome. */
  private async _onTimer(timer: SagaCommandPayload): Promise<SagaHandled> {
    return await this._inTransaction(timer.commandId, async (tx, signals) => {
      const instance = await this._lock(tx, timer.sagaId);
      if (instance === null || !this._awaits(instance, timer, 'timer')) {
        this._warnForeign(instance, timer, 'timer');
        return SAGA_HANDLED.stale;
      }
      const time = this._momentAfter(instance);
      const definition = this._definitionOf(instance);
      const step = this._stepOf(definition, instance);
      const transition = SagaTransitions.failure(
        definition,
        instance,
        {
          error: `no participant reply within ${String(step.timeoutMs)} ms`,
          retryable: true,
          uncertain: true,
          timedOut: true,
        },
        time.at,
        this._random,
      );
      await this._apply(tx, instance, transition, time, signals);
      return SAGA_HANDLED.failureRecorded;
    });
  }

  /**
   * One transaction per message: the inbox mark by `messageId` and the work together.
   * Metric signals come after commit; on a transaction retry (40001), again.
   */
  private async _inTransaction(
    messageId: string,
    work: (tx: OutboxTransaction, signals: SagaSignal[]) => Promise<SagaHandled>,
  ): Promise<SagaHandled> {
    let signals: SagaSignal[] = [];
    try {
      const handled = await this._transaction(async (tx) => {
        signals = [];
        // The inbox mark is by the orchestrator clock, like everything else in the
        // transition; the time of the transition itself is taken later, under the row lock.
        const once = await this._deps.inbox.once(
          tx,
          this._consumer,
          messageId,
          () => work(tx, signals),
          this._clock(),
        );
        return once.processed ? once.result : SAGA_HANDLED.duplicate;
      });
      this._emit(signals);
      return handled;
    } catch (error) {
      if (error instanceof SagaDefinitionUnavailableError) {
        this._emit([
          {
            kind: 'definitionUnavailable',
            event: { saga: error.saga, version: error.version, reason: error.reason },
          },
        ]);
      }
      throw error;
    }
  }

  /**
   * The instance under the lock. No row means the message is stale: the instance was
   * deleted by `prune` (and the remote step timer was still waiting for its due time) or the reply came
   * after the deletion. An error here would be deterministic: delivery retries,
   * then DEAD, for every deleted saga with a waiting timer.
   */
  private async _lock(tx: OutboxTransaction, sagaId: string): Promise<SagaInstance | null> {
    const instance = await this._store.lock(tx, sagaId);
    if (instance === null) {
      this._warn(
        `[pg-saga] a message to instance ${sagaId}, which does not exist (deleted by prune?): stale`,
      );
    }
    return instance;
  }

  private _warn(message: string): void {
    try {
      this._logger.warn(message);
    } catch {
      // Observation has no right to break the delivery.
    }
  }

  /**
   * The transition time is taken after the row lock: the mark is no earlier than the last
   * move (`sagaTimeAfter`), the due times are from our own clock (`SagaMoment`).
   */
  private _momentAfter(instance: SagaInstance): SagaMoment {
    const own = this._clock();
    return { at: sagaTimeAfter(own, instance), own };
  }

  /**
   * A command or a timer with the address the instance waits for, but with a foreign id: this is
   * a message of a previous incarnation of the same id (before `prune`), or a command of a
   * manual retry from the admin/CLI of version 0.1.0, which does not know incarnations and
   * would leave the instance standing in a new generation. It is not applied (`stale`),
   * but not silently either: without a log line such an instance is visible only in the
   * stalled report.
   */
  private _warnForeign(
    instance: SagaInstance | null,
    message: SagaCommandPayload,
    kind: 'command' | 'timer',
  ): void {
    if (
      instance !== null &&
      SAGA_ACTIVE_STATUSES.includes(instance.status) &&
      message.generation === instance.generation &&
      message.phase === SagaTransitions.phaseOf(instance) &&
      message.stepIndex === instance.stepIndex &&
      message.attempt === instance.attempt &&
      !sagaMessageBelongs(kind, instance, message)
    ) {
      this._warn(
        `[pg-saga] ${kind === 'command' ? 'command' : 'timer'} ${message.commandId} with the address instance ` +
          `${instance.id} waits for was not issued by it (a previous incarnation or a manual retry from the 0.1.0 admin/CLI): not applied; ` +
          'retry the instance with the admin of the current version',
      );
    }
  }

  /**
   * The instance waits for exactly this message: active, the same generation, phase, step and
   * attempt, and the message was issued by this incarnation (the id from the creation moment).
   */
  private _awaits(instance: SagaInstance, message: SagaCommandPayload, kind: 'command' | 'timer'): boolean {
    return (
      SAGA_ACTIVE_STATUSES.includes(instance.status) &&
      message.generation === instance.generation &&
      message.phase === SagaTransitions.phaseOf(instance) &&
      message.stepIndex === instance.stepIndex &&
      message.attempt === instance.attempt &&
      sagaMessageBelongs(kind, instance, message)
    );
  }

  /**
   * The notification of a cancellation that finished the saga at once (`SagaTransitions.cancel`):
   * the instance is compensated, and the command address is its own (the cancellation generation,
   * compensation, the step and attempt at which it was cancelled). There is no other command with this
   * address: the cancellation generation issues nothing but the notification.
   */
  private _isCancelNotice(instance: SagaInstance, command: SagaCommandPayload): boolean {
    return (
      instance.status === SAGA_STATUS.compensated &&
      command.generation === instance.generation &&
      command.phase === SAGA_PHASE.compensate &&
      command.stepIndex === instance.stepIndex &&
      command.attempt === instance.attempt &&
      sagaMessageBelongs('command', instance, command)
    );
  }

  /**
   * The definition the instance was started with: the same version AND the same steps.
   * Otherwise a refusal with a reason; the instance is not touched.
   */
  private _definitionOf(instance: SagaInstance): SagaDefinition {
    const definition = this._definitions.get(instance.name)?.get(instance.version);
    if (definition === undefined) {
      throw new SagaDefinitionUnavailableError(
        instance.name,
        instance.version,
        `the version is not registered in this process (present: ${
          [...(this._definitions.get(instance.name)?.keys() ?? [])].join(', ') || 'none'
        }); instance ${instance.id} waits for a replica that has it`,
      );
    }
    if (instance.stepIndex < 0 || instance.stepIndex >= instance.steps.length) {
      // The row was edited by hand or by a migration: the reason is explicit, not a bare Error.
      throw new SagaDefinitionUnavailableError(
        instance.name,
        instance.version,
        `step ${instance.stepIndex} is outside the steps of instance ${instance.id} (it has ${instance.steps.length})`,
      );
    }
    const names = definition.steps.map((step) => step.name);
    if (
      names.length !== instance.steps.length ||
      names.some((name, index) => name !== instance.steps[index])
    ) {
      throw new SagaDefinitionUnavailableError(
        instance.name,
        instance.version,
        `the definition steps [${names.join(', ')}] diverged from those recorded in instance ${instance.id} ` +
          `[${instance.steps.join(', ')}]: changing the steps requires a new version`,
      );
    }
    return definition;
  }

  private _stepOf(definition: SagaDefinition, instance: SagaInstance): SagaStep {
    const step = definition.steps[instance.stepIndex];
    if (step === undefined) {
      throw new Error(`pg-saga: saga ${definition.name} has no step ${instance.stepIndex}`);
    }
    return step;
  }

  /** A local step or its compensation in the transition transaction; a failure is a `SagaStepFailure`. */
  private async _runLocal(
    tx: OutboxTransaction,
    instance: SagaInstance,
    step: SagaStep,
    delivery: AbortSignal | undefined,
  ): Promise<SagaContext> {
    const phase = SagaTransitions.phaseOf(instance);
    const run = phase === SAGA_PHASE.execute ? step.execute : step.compensate;
    if (run === null) {
      throw new Error(`pg-saga: step ${step.name} has no ${phase}`);
    }
    // The ceiling applies to the step SQL too: cancelling the wait in the process does not stop
    // the query on the server: without statement_timeout it would hold the instance row
    // and the connection until it ends. The setting is transactional (is_local) and
    // is restored after the step: the transition and the next step run without it.
    // A definition assembled past the builder may carry null: there is still a ceiling,
    // the default one, otherwise the step would hang until the relay cut the delivery.
    const limitMs = step.timeoutMs ?? SAGA_DEFAULTS.localStepTimeoutMs;
    const restore = await SagaOrchestrator._limitStatements(tx, limitMs);
    const timeout = new AbortController();
    const signal = delivery === undefined ? timeout.signal : AbortSignal.any([timeout.signal, delivery]);
    // The step transaction closes together with the step, and at the moment of a failure by
    // the signal, before the rollback: abandoned code does not write past the transaction. Every
    // step query gets the REST of the budget as its ceiling: a query started late does not
    // outlive the step ceiling on the server and does not delay ROLLBACK.
    const fence = sagaFencedTransaction(tx, step.name, { deadline: performance.now() + limitMs, limitMs });
    signal.addEventListener('abort', fence.close, { once: true });
    const timer = setTimeout(() => timeout.abort(new SagaStepTimeoutError(limitMs)), limitMs);
    try {
      const output = await raceSignal(
        Promise.resolve().then(() =>
          run({
            tx: fence.tx,
            context: sagaFrozenContext(instance.context) as never,
            sagaId: instance.id,
            stepKey: SagaOrchestrator._stepKey(instance, phase),
            executeStepKey: SagaOrchestrator._stepKey(instance, SAGA_PHASE.execute),
            attempt: instance.attempt,
            signal,
          }),
        ),
        signal,
      );
      await tx.execute(sql`SELECT set_config('statement_timeout', ${restore}, true)`);
      return phase === SAGA_PHASE.execute ? sagaOutput(`step ${step.name}`, output) : {};
    } catch (error) {
      if (delivery?.aborted === true && !timeout.signal.aborted) {
        // The relay abandoned the delivery (a ceiling, a stop): this is not a step failure, the relay will retry.
        throw error;
      }
      // The step ceiling is enforced either by the timer here or by the server (57014 from
      // statement_timeout), whichever comes first; the outcome is the same: a step timeout.
      const timedOut = timeout.signal.aborted || SagaOrchestrator._hasCode(error, '57014');
      // The step caught an error of its SQL and returned: the transaction is aborted (25P02), and
      // the very next statement, restoring the SQL ceiling, fails. This is a step
      // failure (with a clear reason), not an infrastructure one: otherwise delivery retries
      // until DEAD and a running state forever.
      const swallowed = !timedOut && SagaOrchestrator._hasCode(error, '25P02');
      throw new SagaStepFailure(
        timeout.signal.aborted
          ? timeout.signal.reason
          : timedOut
            ? new SagaStepTimeoutError(limitMs)
            : swallowed
              ? new Error(`step ${step.name} swallowed an SQL error: the transaction is aborted (25P02)`, {
                  cause: error,
                })
              : error,
      );
    } finally {
      clearTimeout(timer);
      signal.removeEventListener('abort', fence.close);
      fence.close();
    }
  }

  /** A command to a remote participant and a reply timer, in the same transaction. */
  private async _dispatch(
    tx: OutboxTransaction,
    instance: SagaInstance,
    definition: SagaDefinition,
    step: SagaStep,
    command: SagaCommandPayload,
    time: SagaMoment,
  ): Promise<void> {
    const phase = SagaTransitions.phaseOf(instance);
    const build = phase === SAGA_PHASE.execute ? step.command : step.compensation;
    if (build === null) {
      throw new Error(`pg-saga: remote step ${step.name} has no ${phase}`);
    }
    const stepKey = SagaOrchestrator._stepKey(instance, phase);
    let remote: SagaRemoteCommand;
    try {
      remote = build({
        context: sagaFrozenContext(instance.context) as never,
        sagaId: instance.id,
        stepKey,
        executeStepKey: SagaOrchestrator._stepKey(instance, SAGA_PHASE.execute),
        attempt: instance.attempt,
      });
      if (typeof remote?.eventType !== 'string' || remote.eventType.length === 0) {
        throw new SagaPayloadError(`command of step ${step.name}: no eventType`);
      }
      if (remote.aggregateType === SAGA_AGGREGATE_TYPE.command) {
        // The aggregate of the saga's own commands: a command to a participant that is down would, with
        // FIFO per aggregate, hold up the compensations and the cancellation of this instance.
        throw new SagaPayloadError(
          `command of step ${step.name}: aggregateType "${SAGA_AGGREGATE_TYPE.command}" is the aggregate of the saga's own commands`,
        );
      }
    } catch (error) {
      throw new SagaStepFailure(error);
    }
    const key = {
      sagaId: instance.id,
      incarnation: instance.incarnation,
      generation: command.generation,
      phase: command.phase,
      stepIndex: command.stepIndex,
      attempt: command.attempt,
    };
    const meta: SagaCommandMeta = {
      commandId: sagaMessageId.remote(key),
      sagaId: instance.id,
      saga: definition.name,
      version: definition.version,
      generation: instance.generation,
      phase,
      stepIndex: instance.stepIndex,
      step: step.name,
      attempt: instance.attempt,
      stepKey,
      ...(instance.incarnation === null ? {} : { incarnation: instance.incarnation }),
      ...(phase === SAGA_PHASE.compensate
        ? { executeStepKey: SagaOrchestrator._stepKey(instance, SAGA_PHASE.execute) }
        : {}),
    };
    const timerId = sagaMessageId.timer(key);
    const aggregateType = sagaRemoteAggregateType(remote, instance.stepIndex);
    const created = await this._remoteCreatedAt(tx, aggregateType, instance.id, time.own);
    const messages: NewOutboxMessage[] = [
      {
        id: meta.commandId,
        // The aggregate is the step participant and the instance (`sagaRemoteAggregateType`): with
        // FIFO per aggregate a command to a participant that is down (relay retries for up to a day)
        // holds up only the commands to THE SAME participant of this instance (its own
        // refund does not overtake the charge), not the compensations of live participants
        // and not the commands of the saga itself.
        aggregateType,
        aggregateId: instance.id,
        eventType: remote.eventType,
        payload: { sagaCommand: meta, data: remote.payload },
        ...(remote.headers === undefined ? {} : { headers: remote.headers }),
      },
      {
        // Every timer has its own aggregate: with FIFO per aggregate (outbox
        // `ordering: aggregate`) a timer with deferred delivery in the instance
        // aggregate would hold up the participant reply and the next command behind it
        // until its due time: the step would falsely fail by timeout.
        id: timerId,
        aggregateType: SAGA_AGGREGATE_TYPE.timer,
        aggregateId: timerId,
        eventType: this.eventTypes.timer,
        payload: { ...command, commandId: timerId },
        // The timeoutMs of a remote step was checked at registration (`_checkShape`).
        // The due time is from our own clock (`SagaMoment`), not from the transition mark; from
        // the moment the command is written, if it was placed behind an event from a clock ahead.
        deliverAt: new Date(created.getTime() + (step.timeoutMs ?? 0)),
      },
    ];
    try {
      await this._deps.outbox.enqueue(tx, messages, created);
    } catch (error) {
      // A command the outbox will NEVER write (not JSON, NUL, a payload
      // larger than maxPayloadBytes, headers without the option, an eventType longer than
      // varchar(64), …) is a step failure without retries, not a delivery failure: that one
      // would be retried until DEAD, and the instance would stay running forever.
      if (sagaEnqueueRejected(error)) {
        throw new SagaStepFailure(
          new SagaPayloadError(
            `the command of step ${step.name} cannot be written to the outbox: ${sagaErrorText(error)}`,
          ),
        );
      }
      throw error;
    }
    await this._store.awaitUntil(tx, instance.id, messages[1]?.deliverAt ?? created, time.at);
    await this._store.append(
      tx,
      instance.id,
      [
        {
          event: SAGA_JOURNAL_EVENT.stepDispatched,
          phase,
          stepIndex: instance.stepIndex,
          step: step.name,
          attempt: instance.attempt,
          generation: instance.generation,
          detail: remote.eventType,
        },
      ],
      time.at,
    );
  }

  /**
   * The moment a command to a participant is written: our own clock, and strictly later than a waiting
   * event of the same aggregate when the outbox orders by aggregate. Otherwise
   * a command from a lagging clock (or the same one, to the millisecond) would get into the FIFO
   * AHEAD of the waiting one: a refund would overtake a charge sent from a replica whose clock is
   * ahead. Such a command waits until our own clock reaches its moment:
   * the price of ordering with clock skew; without a waiting predecessor there is no wait.
   */
  private async _remoteCreatedAt(
    tx: OutboxTransaction,
    aggregateType: string,
    aggregateId: string,
    own: Date,
  ): Promise<Date> {
    const config = this._deps.outbox.config;
    if (config.ordering === null || config.ordering === undefined) {
      return own;
    }
    const ahead = await sagaAggregateAheadMs(tx, config, { type: aggregateType, id: aggregateId }, own);
    return ahead === null || ahead < 0 ? own : new Date(own.getTime() + Math.floor(ahead) + 1);
  }

  /** Write a transition: the state, the journal, the next command, in the step transaction. */
  private async _apply(
    tx: OutboxTransaction,
    instance: SagaInstance,
    transition: SagaTransition,
    time: SagaMoment,
    signals: SagaSignal[],
  ): Promise<void> {
    const delayMs = transition.command?.delayMs ?? null;
    const deliverAt = delayMs === null ? null : new Date(time.own.getTime() + delayMs);
    await this._store.update(tx, instance.id, transition.state, time.at, deliverAt);
    await this._store.append(tx, instance.id, transition.journal, time.at);
    if (transition.command !== null) {
      await this._enqueueCommand(tx, instance, transition.command, deliverAt, time.own);
    }
    signals.push(...transition.signals);
  }

  /** A command to the saga executor; `deliverAt` and `own` are by our own clock (`SagaMoment`). */
  private async _enqueueCommand(
    tx: OutboxTransaction,
    instance: Pick<SagaInstance, 'id' | 'incarnation'>,
    draft: SagaCommandDraft,
    deliverAt: Date | null,
    own: Date,
  ): Promise<void> {
    const sagaId = instance.id;
    const address = {
      sagaId,
      generation: draft.generation,
      phase: draft.phase,
      stepIndex: draft.stepIndex,
      attempt: draft.attempt,
    };
    const payload: SagaCommandPayload = {
      commandId: sagaMessageId.command({ ...address, incarnation: instance.incarnation }),
      ...address,
    };
    await this._deps.outbox.enqueue(
      tx,
      [
        {
          id: payload.commandId,
          // A deferred command (a retry pause) is in its own aggregate: with FIFO per
          // aggregate (outbox `ordering: aggregate`), while not yet due, it
          // would hold up a command queued later (the next step after a
          // late success of an earlier attempt, compensations after a cancellation) until
          // its due time, minutes for a compensation. The order of the saga's own commands
          // is not needed: they are kept in order by the row lock and the address check.
          aggregateType: deliverAt === null ? SAGA_AGGREGATE_TYPE.command : SAGA_AGGREGATE_TYPE.deferred,
          aggregateId: deliverAt === null ? sagaId : payload.commandId,
          eventType: this.eventTypes.command,
          payload,
          ...(deliverAt === null ? {} : { deliverAt }),
        },
      ],
      own,
    );
  }

  private _emit(signals: readonly SagaSignal[]): void {
    const metrics = this._deps.metrics;
    if (metrics === undefined) {
      return;
    }
    for (const signal of signals) {
      try {
        (metrics[signal.kind] as ((event: unknown) => void) | undefined)?.call(metrics, signal.event);
      } catch (error) {
        try {
          this._logger.warn(`[pg-saga] metrics hook ${signal.kind} failed: ${sagaErrorText(error)}`);
        } catch {
          // The logger failed too: observation has no right to break the saga.
        }
      }
    }
  }

  /**
   * A definition assembled past `defineSaga` is checked the same way as by
   * the builder: otherwise an empty saga or a long step name would surface as a server
   * refusal in the middle of a transition transaction instead of at startup.
   */
  private static _checkShape(definition: SagaDefinition): void {
    sagaName('definition.name', definition.name);
    integer('definition.version', definition.version, 1);
    if (!Array.isArray(definition.steps) || definition.steps.length === 0) {
      throw new SagaConfigError('definition.steps', `saga ${definition.name} has no steps`);
    }
    const names = new Set<string>();
    for (const step of definition.steps) {
      const field = `step ${sagaValueText(step?.name)} of saga ${definition.name}`;
      sagaName(`step of saga ${definition.name}`, step?.name);
      if (names.has(step.name)) {
        // As in the builder: steps are told apart by name (the journal, reports, version checks).
        throw new SagaConfigError(field, 'the step name is repeated');
      }
      names.add(step.name);
      // Everything a transition would otherwise stumble on in the middle of a delivery (and repeat
      // until DEAD, leaving the instance running) is refused at startup.
      const fn = (value: unknown): boolean => typeof value === 'function';
      const fnOrNull = (value: unknown): boolean => value === null || fn(value);
      const local = step.kind === 'local' && fn(step.execute) && step.command === null;
      const remote = step.kind === 'remote' && fn(step.command) && step.execute === null;
      if (
        !(local || remote) ||
        !fnOrNull(step.compensate) ||
        !fnOrNull(step.compensation) ||
        (local && step.compensation !== null) ||
        (remote && step.compensate !== null)
      ) {
        throw new SagaConfigError(
          field,
          'kind local with execute (and compensate) or remote with command (and compensation), as in the builder',
        );
      }
      if (remote || step.timeoutMs !== null) {
        integer(`${field}: timeoutMs`, step.timeoutMs, 1);
      }
      for (const [name, retry] of [
        ['retry', step.retry],
        ['compensationRetry', step.compensationRetry],
      ] as const) {
        integer(`${field}: ${name}.maxAttempts`, retry?.maxAttempts, 1);
        integer(`${field}: ${name}.backoffMs`, retry?.backoffMs, 0);
        integer(`${field}: ${name}.maxBackoffMs`, retry?.maxBackoffMs, retry.backoffMs);
      }
    }
  }

  /**
   * Every local step must fit into the relay delivery ceiling together with
   * waiting for the instance row and ROLLBACK after a failure
   * (`timeoutMs + lockTimeoutMs + rollbackTimeoutMs`): otherwise the relay cuts the
   * delivery before the failure is recorded, the delivery is retried until DEAD, and the instance
   * freezes. The ceilings are those of the runner that applies them
   * (`sagaRunnerLimits`); for an own wrapper, from the orchestrator settings and
   * `SAGA_DEFAULTS.rollbackTimeoutMs`. A violation is a `register` refusal.
   */
  private _checkDelivery(definition: SagaDefinition): void {
    const ceiling = this._deliveryTimeoutMs;
    const limits = sagaRunnerLimits.get(this._transaction);
    const idle = limits?.idleInTransactionTimeoutMs;
    const lockMs = limits?.lockTimeoutMs ?? this._lockTimeoutMs;
    const rollbackMs = limits?.rollbackTimeoutMs ?? SAGA_DEFAULTS.rollbackTimeoutMs;
    for (const step of definition.steps) {
      const stepMs = step.timeoutMs ?? SAGA_DEFAULTS.localStepTimeoutMs;
      if (step.kind === 'local' && idle !== undefined && stepMs >= idle) {
        // A step between its own queries is transaction idle time: the server would cut
        // a legitimate step before its own ceiling.
        throw new SagaConfigError(
          'timeoutMs',
          `step ${step.name} of saga ${definition.name}@${definition.version}: timeoutMs ${String(step.timeoutMs)} ms ` +
            `is not less than the transaction idle ceiling ${idle} ms (sagaTransactionRunner idleInTransactionTimeoutMs)`,
        );
      }
      const budget = stepMs + lockMs + rollbackMs;
      if (step.kind === 'local' && budget >= ceiling) {
        throw new SagaConfigError(
          'timeoutMs',
          `step ${step.name} of saga ${definition.name}@${definition.version}: timeoutMs ${String(step.timeoutMs)} ms ` +
            `+ row wait ${lockMs} ms + ROLLBACK ${rollbackMs} ms is not less than the relay delivery ceiling ${ceiling} ms ` +
            '(outbox.config.deliveryTimeoutMs): the relay will cut the delivery before the failure is recorded',
        );
      }
    }
  }

  /** SQLSTATE `code` somewhere in the `cause` chain (the driver wraps the server error). */
  private static _hasCode(error: unknown, code: string): boolean {
    let current: unknown = error;
    for (let depth = 0; depth < 5 && current !== null && typeof current === 'object'; depth += 1) {
      if ((current as { code?: unknown }).code === code) {
        return true;
      }
      current = (current as { cause?: unknown }).cause;
    }
    return false;
  }

  /** statement_timeout = the step ceiling until the step ends; returns the previous value. */
  private static async _limitStatements(tx: OutboxTransaction, timeoutMs: number): Promise<string> {
    const previous = await sagaQuery(tx, sql`SELECT current_setting('statement_timeout') AS value`);
    await tx.execute(sql`SELECT set_config('statement_timeout', ${`${String(timeoutMs)}ms`}, true)`);
    return String((previous.rows[0] as { value: unknown } | undefined)?.value ?? '0');
  }

  private static _stepKey(instance: SagaInstance, phase: string): string {
    return sagaStepKey(instance, phase, instance.stepIndex);
  }
}
